# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Consume genuine Source exports into bounded typed graph cells and independently rederive them."""

import asyncio
import json
import re
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass
from datetime import date, datetime
from uuid import UUID, uuid4

import asyncpg

from process.network_address_projection import _identifier
from process.network_fhir_plan_tier_graph import PLAN_EVIDENCE_DDL
from process.network_fhir_retained_capture_contract import registry_location_id
from process.network_fhir_source_witness_contract import (
    COMPLETION_CONTRACT,
    CONTRACT,
    SourceWitnessCompletionOrigin,
    is_completion_v3_origin,
    is_profile_header_schema,
    source_origin,
    source_resource_marker_valid,
)
from process.network_fhir_typed_contract import (
    ADDRESS_FIELDS,
    AFFILIATION_SUBJECT_POLICY,
    CELL_COLUMNS,
    HYPEREDGE_KINDS,
    KINDS,
    PAIR_COLUMNS,
    PLAN_TIER_CONTRACT,
    ROLE_NPI_POLICY,
    V7_KINDS,
    TypedFHIRGraphStage,
    capture_address_ruleset,
    graph_document,
    policy_date,
    require,
    uses_primary_organization_affiliation,
    uses_role_npi_policy,
    validate_graph_document,
)
from process.network_fhir_typed_hyperedge import (
    HYPEREDGE_COLUMNS,
    HYPEREDGE_DDL,
    HYPEREDGE_KEYS,
    HYPEREDGE_PRIMARY_KEYS,
    HYPEREDGE_UNINDEXED_DDL,
    HYPEREDGE_UNIQUE_CONSTRAINTS,
    V7_EXTRA_PRIMARY_KEYS,
    V7_EXTRA_UNINDEXED_DDL,
    check_hyperedges_in_replay,
    hyperedge_pair_counts,
    produce_stage_hyperedges,
)
from process.network_fhir_typed_office_lookup import copy_bytes_chunks, copy_from_query_to_consumer
from process.network_fhir_typed_sql import (
    ADDRESS_DDL,
    ADDRESS_UNINDEXED_DDL,
    CELL_DDL,
    CELL_UNINDEXED_DDL,
    CHECKER_DDL,
    CHECKER_PAIR_SQL,
    LOCATION_LOOKUP_DDL,
    LOCATION_LOOKUP_INSERT_SQL,
    LOCATION_STREAM_SQL,
    NETWORK_LOOKUP_DDL,
    NETWORK_LOOKUP_INSERT_SQL,
    NETWORK_STREAM_SQL,
    PAIR_BULK_ROLE_PAGE_SIZE,
    PAIR_DDL,
    PAIR_ROLE_PAGE_SIZE,
    PAIR_UNINDEXED_DDL,
    PLAN_TIER_CHECKER_PAIR_SQL,
    PLAN_TIER_PROJECT_SQL,
    PRIMARY_ORG_PROJECT_SQL,
    PRIMARY_ORG_ROLE_NPI_PROJECT_SQL,
    PRODUCER_PAIR_SQL,
    PRODUCER_PLAN_TIER_PAIR_SQL,
    PROJECT_SQL,
    ROLE_NPI_PROJECT_SQL,
    ROLE_STREAM_SQL,
    SUBJECT_LOOKUP_DDL,
    SUBJECT_LOOKUP_INSERT_SQL,
    SUBJECT_STREAM_SQL,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.registry_fhir_catalog_extraction import (
    _EQUIVALENT_REFERENCE_SOURCE_URIS,
    is_source_resource_id_for_kind,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

_RESOURCE_FIELDS = {
    "dataset_id",
    "resource_type",
    "resource_id",
    "payload_hash",
    "payload_json",
    "acquired_resource_sha256",
}
_LEGACY_DDL = {
    "cells": CELL_DDL,
    "addresses": ADDRESS_DDL,
    "pairs": PAIR_DDL,
    "checks": CHECKER_DDL,
    "plans": PLAN_EVIDENCE_DDL,
}
_DDL = {
    "cells": CELL_DDL,
    "addresses": ADDRESS_DDL,
    **HYPEREDGE_DDL,
    "checks": CHECKER_DDL,
    "plans": PLAN_EVIDENCE_DDL,
}
_UNINDEXED_DDL = {
    "cells": CELL_UNINDEXED_DDL,
    "addresses": ADDRESS_UNINDEXED_DDL,
    "pairs": PAIR_UNINDEXED_DDL,
    **HYPEREDGE_UNINDEXED_DDL,
    **V7_EXTRA_UNINDEXED_DDL,
}
_STAGE_PRIMARY_KEYS = {
    "cells": "resource_type,resource_id",
    "addresses": "raw_key",
    "pairs": "resource_type,resource_id,network_source_key,location_resource_id",
    **HYPEREDGE_PRIMARY_KEYS,
    **V7_EXTRA_PRIMARY_KEYS,
}
_VALID_STAGE_TABLE_SETS = (
    {"cells", "addresses", "pairs"},
    {"cells", "addresses", "pairs", "checks"},
    set(_LEGACY_DDL),
    {"cells", "addresses", *HYPEREDGE_KINDS},
    {"cells", "addresses", *HYPEREDGE_KINDS, "checks"},
    set(_DDL),
    set(V7_KINDS),
)
_DATE = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-][0-9]{2}:[0-9]{2}))?"
)


@dataclass(frozen=True)
class _TypedCellPolicy:
    """Per-capture typed cell projection switches."""

    has_plan_tiers: bool = False
    has_primary_org_fallback: bool = False
    has_role_npi_policy: bool = False


_DEFAULT_CELL_POLICY = _TypedCellPolicy()


async def bind_typed_graph_stage(connection, *, schema_name, table_names, document=None):
    """Bind the qualified graph names used by the caller's transaction."""
    require(connection.is_in_transaction(), "transaction_required")
    _identifier(schema_name)
    require(type(table_names) is dict and set(table_names) in _VALID_STAGE_TABLE_SETS, "tables")
    for name in table_names.values():
        _identifier(name)
    return TypedFHIRGraphStage(
        dict(table_names),
        schema_name=schema_name,
        document=validate_graph_document(document) if document is not None else None,
    )


def _raw_key(prefix=""):
    fields = ",".join(prefix + field for field in ADDRESS_FIELDS)
    return "encode(sha256(convert_to(jsonb_build_array(" + fields + ")::text,'UTF8')),'hex')"


@asynccontextmanager
async def _workspace(connection, *, plan_tiers=False, factored=True):
    """A savepoint owns every temporary object; any incomplete pass restarts from zero."""
    require(connection.is_in_transaction(), "transaction_required")
    definitions = _DDL if factored else _LEGACY_DDL
    definitions_by_kind = {
        kind: definition for kind, definition in definitions.items() if plan_tiers or kind != "plans"
    }
    names_by_kind = {kind: "fhir_typed_" + kind + "_" + uuid4().hex for kind in definitions_by_kind}
    stage, transaction = None, connection.transaction()
    await drain_operation(transaction.start(), preserve_cancellation=True)
    try:
        for kind, definition in definitions_by_kind.items():
            await connection.execute(
                "CREATE TEMP TABLE " + _identifier(names_by_kind[kind]) + "(" + definition + ") ON COMMIT DROP"
            )
        await connection.execute("CREATE INDEX ON " + _identifier(names_by_kind["addresses"]) + "(address_key)")
        stage = await bind_typed_graph_stage(connection, schema_name="pg_temp", table_names=names_by_kind)
        yield stage
        stage.active = False
        for name in reversed(tuple(names_by_kind.values())):
            await drain_operation(
                connection.execute("DROP TABLE pg_temp." + _identifier(name)), preserve_cancellation=True
            )
        await drain_operation(transaction.commit(), preserve_cancellation=True)
    except BaseException:
        if stage is not None:
            stage.active = False
        try:
            await drain_operation(transaction.rollback(), preserve_cancellation=False)
        except BaseException:
            connection.terminate()
        raise


def _page_rows(page, origin, counts, after):
    require(type(page) is tuple and 0 < len(page) <= 1000, "page_bounds")
    require(
        len(json.dumps(page, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()) <= 8 * 1024**2,
        "page_bounds",
    )
    wire_rows = []
    is_completion_v3 = is_completion_v3_origin(origin)
    for resource_row in page:
        require(type(resource_row) is dict and set(resource_row) == _RESOURCE_FIELDS, "resource_shape")
        require(
            resource_row["dataset_id"] == origin.dataset_id
            and source_resource_marker_valid(resource_row["acquired_resource_sha256"], completion_v3=is_completion_v3),
            "resource_scope",
        )
        kind, identity = resource_row["resource_type"], resource_row["resource_id"]
        require(
            type(kind) is str and kind in counts and is_source_resource_id_for_kind(kind, identity),
            "resource_identity",
        )
        key = kind, identity
        require(after is None or after < key, "resource_order")
        require(
            type(resource_row["payload_hash"]) is str and re.fullmatch(r"[0-9a-f]{64}", resource_row["payload_hash"]),
            "resource_hash",
        )
        counts[kind] += 1
        require(counts[kind] <= dict(origin.resource_counts)[kind], "resource_counts")
        after = key
        if kind in KINDS:
            wire_rows.append(
                {
                    "resource_type": kind,
                    "resource_id": identity,
                    "payload_hash": resource_row["payload_hash"],
                    "payload_json": resource_row["payload_json"],
                    "site_id": str(registry_location_id(origin.source_id, identity)) if kind == "Location" else None,
                }
            )
    return wire_rows, after


def _typed_page_native_args(native_name, page, origin, counts, after, *, cell_policy, extra_args):
    is_completion_v3 = is_completion_v3_origin(origin)
    if native_name == "prepare_typed_plan_tier_copy":
        return (
            page,
            (origin.dataset_id, origin.source_id),
            (list(counts), list(KINDS)),
            after,
            (is_completion_v3, 8 * 1024**2),
            *extra_args,
        )
    if native_name == "prepare_typed_fhir_copy_page" and cell_policy.has_role_npi_policy:
        copy_flags = (is_completion_v3, cell_policy.has_primary_org_fallback, True)
    elif native_name == "prepare_typed_fhir_copy_page" and cell_policy.has_primary_org_fallback:
        copy_flags = (is_completion_v3, True)
    else:
        copy_flags = is_completion_v3
    return (
        page,
        (origin.dataset_id, origin.source_id),
        (list(counts), list(KINDS)),
        after,
        copy_flags,
        8 * 1024**2,
        *extra_args,
    )


def _call_typed_page_native(
    native_name, page, origin, counts, after, *, cell_policy=_DEFAULT_CELL_POLICY, extra_args=()
):
    """Run one native typed-page helper and translate contract errors into `TypedFHIRGraphError`."""
    require(type(page) is tuple and 0 < len(page) <= 1000, "page_bounds")
    try:
        import ptg2_address_canon as native

        prepare = getattr(native, native_name, None)
    except ImportError:
        prepare = None
    if prepare is None:
        return None
    call_args = _typed_page_native_args(
        native_name,
        page,
        origin,
        counts,
        after,
        cell_policy=cell_policy,
        extra_args=extra_args,
    )
    try:
        prepared = prepare(*call_args)
    except TypeError as error:
        if (
            native_name == "prepare_typed_fhir_copy_page"
            and (cell_policy.has_primary_org_fallback or cell_policy.has_role_npi_policy)
            and ("bool" in str(error) or "tuple" in str(error))
        ):
            return None
        raise
    except UnicodeError:
        require(False, "page_bounds")
    except ValueError as error:
        code = str(error)
        if code in {
            "page_bounds",
            "resource_shape",
            "resource_scope",
            "resource_identity",
            "resource_order",
            "resource_hash",
        }:
            require(False, code)
        if code == "invalid_site_id":
            from process.network_fhir_retained_capture_contract import RetainedFHIRCaptureError

            raise RetainedFHIRCaptureError("retained_fhir_capture_unavailable") from None
        raise
    if prepared is None:
        return None
    encoded_output, projected_count, last_type, last_id, page_counts = prepared
    expected_by_kind = dict(origin.resource_counts)
    for kind, delta in page_counts.items():
        counts[kind] += delta
        require(counts[kind] <= expected_by_kind[kind], "resource_counts")
    return encoded_output, projected_count, (last_type, last_id)


def _prepare_typed_copy_page_fast(
    page, origin, counts, after, *, use_primary_org_fallback=False, has_role_npi_policy=False
):
    """Validate a typed page and build binary COPY bytes for `source_cells` in parallel Rust."""
    return _call_typed_page_native(
        "prepare_typed_fhir_copy_page",
        page,
        origin,
        counts,
        after,
        cell_policy=_TypedCellPolicy(
            has_primary_org_fallback=use_primary_org_fallback,
            has_role_npi_policy=has_role_npi_policy,
        ),
    )


def _prepare_plan_tier_copy_fast(page, origin, counts, after, plan_projection):
    """Build binary COPY bytes for cached plan-tier role pages in parallel Rust."""
    native_cache = getattr(plan_projection, "native_cache", None)
    if native_cache is None:
        return None
    return _call_typed_page_native(
        "prepare_typed_plan_tier_copy",
        page,
        origin,
        counts,
        after,
        extra_args=(native_cache,),
    )


def _prepare_typed_page_fast(page, origin, counts, after):
    """Validate a typed page and build compact projection JSON in one Rust pass when payloads are strings."""
    return _call_typed_page_native("prepare_typed_fhir_page", page, origin, counts, after)


async def _copy_projected_page(connection, stage, copy_bytes, row_count):
    if not row_count:
        return
    copied = await drain_operation(
        connection.copy_to_table(
            stage.names["cells"],
            schema_name=stage.schema_name,
            columns=CELL_COLUMNS,
            source=copy_bytes_chunks(copy_bytes),
            format="binary",
        ),
        preserve_cancellation=True,
    )
    require(copied == "COPY " + str(row_count), "projected_shape")


def _projection_query(plan_table, cell_policy):
    if plan_table:
        return PLAN_TIER_PROJECT_SQL
    if cell_policy.has_primary_org_fallback and cell_policy.has_role_npi_policy:
        return PRIMARY_ORG_ROLE_NPI_PROJECT_SQL
    if cell_policy.has_role_npi_policy:
        return ROLE_NPI_PROJECT_SQL
    if cell_policy.has_primary_org_fallback:
        return PRIMARY_ORG_PROJECT_SQL
    return PROJECT_SQL


async def _project_page_json(
    connection, stage, encoded_json, row_count, *, plan_table=None, cell_policy=_DEFAULT_CELL_POLICY
):
    if not row_count:
        return
    require(
        not (plan_table and (cell_policy.has_primary_org_fallback or cell_policy.has_role_npi_policy)),
        "source_profile",
    )
    query = _projection_query(plan_table, cell_policy)
    inserted = await connection.execute(
        query.format(cells=stage.relation("cells"), plans="pg_temp." + _identifier(plan_table) if plan_table else None),
        encoded_json,
        list(KINDS),
    )
    require(inserted == "INSERT 0 " + str(row_count), "projected_shape")


async def _project_page(connection, stage, rows, *, plan_table=None, cell_policy=_DEFAULT_CELL_POLICY):
    if not rows:
        return
    await _project_page_json(
        connection,
        stage,
        json.dumps(rows, ensure_ascii=False, separators=(",", ":"), allow_nan=False),
        len(rows),
        plan_table=plan_table,
        cell_policy=cell_policy,
    )


def _text(payload, field):
    value = payload.get(field)
    require(value is None or type(value) is str, "raw_field")
    return value


def _refs(payload, field):
    values = payload.get(field)
    if values is None:
        return []
    require(type(values) is list and all(type(value) is str for value in values), "raw_reference")
    return values


def _target(value, kind, base):
    if value is None:
        return None
    prefix = base + "/"
    relative = value
    if value.startswith(prefix):
        relative = value[len(prefix) :]
    else:
        for legacy_prefix in _EQUIVALENT_REFERENCE_SOURCE_URIS.get(prefix, ()):
            if value.startswith(legacy_prefix):
                relative = value[len(legacy_prefix) :]
                break
    kind_prefix = kind + "/"
    if not relative.startswith(kind_prefix):
        return None
    target = relative[len(kind_prefix) :]
    if "?" in target:
        return None
    return target if is_source_resource_id_for_kind(kind, target) else None


def _is_period_allowed(start, end, as_of):
    converted_dates = []
    for value in (start, end):
        if value is None:
            converted_dates.append(None)
            continue
        if _DATE.fullmatch(value) is None:
            return False
        try:
            if len(value) > 10:
                datetime.fromisoformat(value.replace("Z", "+00:00"))
            converted_dates.append(date.fromisoformat(value[:10]))
        except ValueError:
            return False
    start_date, end_date = converted_dates
    return (
        (start_date is None or start_date <= as_of)
        and (end_date is None or end_date >= as_of)
        and (start_date is None or end_date is None or start_date <= end_date)
    )


def _network_reference_targets(references, base, plan_tiers):
    return [
        reference_target
        for reference in references
        if (
            reference_target := reference
            if plan_tiers and re.fullmatch(r"UHCPlanTier/[0-9a-f]{64}", reference)
            else _target(reference, "Organization", base)
        )
        is not None
    ]


def _role_subject_ref(kind, raw_payload, *, use_primary_org_fallback=False):
    if kind == "PractitionerRole":
        return _text(raw_payload, "practitioner_ref")
    participating_org = _text(raw_payload, "participating_organization_ref")
    if not use_primary_org_fallback:
        return participating_org
    primary_org = _text(raw_payload, "organization_ref")
    return participating_org or primary_org


def _decode_raw_payload(resource_row):
    source_payload = resource_row["payload_json"]
    raw_payload = json.loads(source_payload if type(source_payload) is str else json.dumps(source_payload))
    require(type(raw_payload) is dict, "raw_payload")
    return raw_payload


def _identifier_type_texts(identifier_entry):
    system = identifier_entry.get("system") if type(identifier_entry.get("system")) is str else None
    full_parts = [system] if system is not None else []
    label_parts = []
    type_codes = identifier_entry.get("type_codes")
    if type(type_codes) is list:
        for code_item in type_codes:
            if type(code_item) is not dict:
                continue
            code_full_parts = [
                code_item[field] for field in ("system", "code", "display", "text") if type(code_item.get(field)) is str
            ]
            code_label_parts = [
                code_item[field] for field in ("code", "display", "text") if type(code_item.get(field)) is str
            ]
            if code_full_parts:
                full_parts.append(" ".join(code_full_parts))
            if code_label_parts:
                label_parts.append(" ".join(code_label_parts))
    return " ".join(full_parts).lower(), " ".join(label_parts).lower(), system


def _practitioner_role_npi_from_identifiers(raw_payload, fallback_npi):
    identifiers = raw_payload.get("identifiers")
    if type(identifiers) is not list:
        return fallback_npi
    has_labeled_role_npi = False
    best_candidate = None
    for index, identifier_entry in enumerate(identifiers):
        if type(identifier_entry) is not dict:
            continue
        identifier_value = identifier_entry.get("value")
        if (
            type(identifier_value) is not str
            or not identifier_value
            or any(not (0x20 <= ord(ch) <= 0x7E) for ch in identifier_value)
        ):
            continue
        digits = "".join(ch for ch in identifier_value if "0" <= ch <= "9")
        if len(digits) != 10 or not is_valid_npi(digits):
            continue
        full_text, label_text, system = _identifier_type_texts(identifier_entry)
        if "npi" not in full_text and "national provider" not in full_text:
            continue
        has_practitioner = "practitioner" in label_text
        has_organization = "organization" in label_text
        if has_organization != has_practitioner:
            has_labeled_role_npi = True
        if has_organization and not has_practitioner:
            continue
        role_rank = 0 if has_practitioner and not has_organization else 1
        normalized_system = (system or "").strip(" \t\r\n").lower()
        system_rank = 0 if normalized_system == "http://hl7.org/fhir/sid/us-npi" else 1
        candidate = (role_rank, system_rank, index, digits)
        if best_candidate is None or candidate < best_candidate:
            best_candidate = candidate
    if not has_labeled_role_npi:
        return fallback_npi
    return best_candidate[3] if best_candidate is not None else None


def _raw_npi_value(raw_payload, kind, *, has_role_npi_policy):
    raw_npi = raw_payload.get("npi")
    require(raw_npi is None or type(raw_npi) in {str, int}, "raw_npi")
    npi = str(raw_npi) if raw_npi is not None else None
    if kind == "PractitionerRole" and has_role_npi_policy:
        return _practitioner_role_npi_from_identifiers(raw_payload, npi)
    return npi


def _raw_projection(
    resource_row, base, as_of, *, plan_tiers=False, use_primary_org_fallback=False, has_role_npi_policy=False
):
    """Independent raw parser: no producer cells, overlay NPI or Source record-id cache is consulted."""
    raw_payload = _decode_raw_payload(resource_row)
    kind = resource_row["resource_type"]
    is_entity, is_role = (
        kind in {"Organization", "Practitioner"},
        kind in {"PractitionerRole", "OrganizationAffiliation"},
    )
    npi, active, subject = None, None, None
    networks, locations, start, end, status = [], [], None, None, None
    address = [None] * len(ADDRESS_FIELDS)
    if is_entity or is_role:
        npi = _raw_npi_value(raw_payload, kind, has_role_npi_policy=has_role_npi_policy)
        active = raw_payload.get("active")
        require(active is None or type(active) is bool, "raw_active")
    if is_role:
        subject = _role_subject_ref(kind, raw_payload, use_primary_org_fallback=use_primary_org_fallback)
        networks, locations = _refs(raw_payload, "network_refs"), _refs(raw_payload, "location_refs")
        if plan_tiers:
            from process.network_fhir_plan_tier_graph import semantic_network_references

            networks = semantic_network_references(raw_payload, resource_row["plan_network_refs"])
        start, end = _text(raw_payload, "period_start"), _text(raw_payload, "period_end")
    if kind == "Location":
        status = _text(raw_payload, "status")
        address = [_text(raw_payload, field) for field in ADDRESS_FIELDS]
    cells = (
        kind,
        resource_row["resource_id"],
        resource_row["payload_hash"],
        npi,
        active,
        subject,
        networks,
        locations,
        start,
        end,
        status,
        *address,
        UUID(resource_row["site_id"]) if resource_row["site_id"] else None,
    )
    subject_kind = "Practitioner" if kind == "PractitionerRole" else "Organization"
    checks = (
        kind,
        resource_row["resource_id"],
        subject_kind,
        _target(subject, subject_kind, base),
        _network_reference_targets(networks, base, plan_tiers),
        [reference_target for ref in locations if (reference_target := _target(ref, "Location", base)) is not None],
        active is not False and status != "inactive" and (not is_role or _is_period_allowed(start, end, as_of)),
        npi is not None and is_valid_npi(npi) and re.fullmatch(r"[12][0-9]{9}", npi) is not None,
    )
    return cells, checks


async def _check_page(connection, stage, rows, base, as_of, *, plan_tiers=False, cell_policy=_DEFAULT_CELL_POLICY):
    has_plan_tiers = plan_tiers or cell_policy.has_plan_tiers
    projected_rows = [
        _raw_projection(
            row,
            base,
            as_of,
            plan_tiers=has_plan_tiers,
            use_primary_org_fallback=cell_policy.has_primary_org_fallback,
            has_role_npi_policy=cell_policy.has_role_npi_policy,
        )
        for row in rows
    ]
    if projected_rows:
        for table, records in (
            ("cells", [item[0] for item in projected_rows]),
            ("checks", [item[1] for item in projected_rows]),
        ):
            copied = await drain_operation(
                connection.copy_records_to_table(stage.names[table], schema_name=stage.schema_name, records=records),
                preserve_cancellation=True,
            )
            require(copied == "COPY " + str(len(rows)), "copy_count")


def _prepare_copy_page(page, origin, counts, after, options):
    plan_projection, cell_policy = options[2], options[3]
    if plan_projection is not None:
        return _prepare_plan_tier_copy_fast(page, origin, counts, after, plan_projection)
    return _prepare_typed_copy_page_fast(
        page,
        origin,
        counts,
        after,
        use_primary_org_fallback=cell_policy.has_primary_org_fallback,
        has_role_npi_policy=cell_policy.has_role_npi_policy,
    )


async def _consume_page(connection, stage, page, origin, counts, after, options, *, try_fast_copy=True):
    checker, as_of, plan_projection, cell_policy = options
    stage.require_ready(complete=False)
    if not checker:
        if try_fast_copy:
            fast_copy = _prepare_copy_page(page, origin, counts, after, options)
            if fast_copy is not None:
                copy_bytes, projected_count, next_after = fast_copy
                await _copy_projected_page(connection, stage, copy_bytes, projected_count)
                return next_after
        if plan_projection is None:
            fast = _prepare_typed_page_fast(page, origin, counts, after)
            if fast is not None:
                projected_json, projected_count, next_after = fast
                await _project_page_json(
                    connection,
                    stage,
                    projected_json,
                    projected_count,
                    cell_policy=cell_policy,
                )
                return next_after
    source_rows, next_after = _page_rows(page, origin, counts, after)
    if plan_projection is not None:
        source_rows = await plan_projection.prepare(page, source_rows, include_references=checker)
    if checker:
        await _check_page(
            connection,
            stage,
            source_rows,
            origin.source_uri.rstrip("/"),
            as_of,
            cell_policy=cell_policy,
        )
        return next_after
    await _project_page(
        connection,
        stage,
        source_rows,
        **({"plan_table": plan_projection.table} if cell_policy.has_plan_tiers else {}),
        cell_policy=cell_policy,
    )
    return next_after


_STREAM_END = object()


async def _next_witness_page(iterator):
    """Advance the witness iterator and return a sentinel at genuine EOF."""
    try:
        return await anext(iterator)
    except StopAsyncIteration:
        return _STREAM_END


async def _drain_prefetch_task(prefetch_task):
    """Cancel and drain an in-flight prefetch task without leaking background I/O."""
    if prefetch_task is None:
        return
    if not prefetch_task.done():
        prefetch_task.cancel()

    async def _settle():
        try:
            await prefetch_task
        except Exception, asyncio.CancelledError:
            return

    await drain_operation(_settle(), preserve_cancellation=True)


async def _consume_pipelined(iterator, connection, stage, origin, counts, options):
    """Overlap next-page witness fetch/hashing with binary COPY writes after page validation."""
    after, prefetch_task = None, None
    try:
        page = await _next_witness_page(iterator)
        while page is not _STREAM_END:
            stage.require_ready(complete=False)
            fast_copy = _prepare_copy_page(page, origin, counts, after, options)
            if fast_copy is not None:
                copy_bytes, projected_count, next_after = fast_copy
                prefetch_task = asyncio.create_task(_next_witness_page(iterator))
                await _copy_projected_page(connection, stage, copy_bytes, projected_count)
                after = next_after
                page = await prefetch_task
                prefetch_task = None
                continue
            after = await _consume_page(connection, stage, page, origin, counts, after, options, try_fast_copy=False)
            page = await _next_witness_page(iterator)
    finally:
        await _drain_prefetch_task(prefetch_task)
    return after


async def _consume_with_policy(source_export, connection, stage, profile, reviewed, *, checker, as_of, cell_policy):
    origin = source_origin(reviewed)
    counts, after = dict.fromkeys(dict(origin.resource_counts), 0), None
    selection = (
        {"origin": reviewed}
        if checker
        else {key: getattr(reviewed, key) for key in ("source_id", "endpoint_id", "dataset_id")}
    )
    from process.network_fhir_plan_tier_graph import plan_tier_source_projection

    async with (
        plan_tier_source_projection(connection, table_name=stage.names.get("plans"))
        if cell_policy.has_plan_tiers
        else nullcontext(None) as plan_projection,
        source_export(source_profile=profile, **selection) as export,
    ):
        require(type(export) is dict and set(export) == {"contract", "origin", "resources"}, "source_export")
        contract = COMPLETION_CONTRACT if type(origin) is SourceWitnessCompletionOrigin else CONTRACT
        require(export["contract"] == contract and source_origin(export["origin"]) == origin, "source_origin")
        require(callable(export["resources"]), "source_export")
        iterator = export["resources"]()
        options = (checker, as_of, plan_projection, cell_policy)
        try:
            if not checker:
                after = await _consume_pipelined(iterator, connection, stage, origin, counts, options)
            else:
                async for page in iterator:
                    after = await _consume_page(connection, stage, page, origin, counts, after, options)
        finally:
            await drain_operation(iterator.aclose(), preserve_cancellation=True)
        require(counts == dict(origin.resource_counts), "source_counts")
    # Only normal return after true iterator EOF and successful Source context exit is accepted.
    return sum(counts.values())


async def _consume(source_export, connection, stage, profile, reviewed, *, checker, as_of, plan_tiers=False):
    origin = source_origin(reviewed)
    cell_policy = _TypedCellPolicy(
        has_plan_tiers=plan_tiers,
        has_primary_org_fallback=uses_primary_organization_affiliation(origin.source_id),
        has_role_npi_policy=uses_role_npi_policy(origin.source_id),
    )
    return await _consume_with_policy(
        source_export,
        connection,
        stage,
        profile,
        reviewed,
        checker=checker,
        as_of=as_of,
        cell_policy=cell_policy,
    )


def _valid_canonical_address_records(pending_by_key, canonical):
    records = []
    for (raw_key, address_values), result in zip(pending_by_key.items(), canonical, strict=True):
        address_key, identity_key = result if type(result) is tuple else (result["address_key"], result["identity_key"])
        if address_key is not None and identity_key is not None:
            records.append((raw_key, *address_values, UUID(address_key), identity_key))
    return records


async def _canonical_address_records(connection, stage, address_rows, fields):
    import ptg2_address_canon as native

    pending_by_key = {}
    for address_row in address_rows:
        address_values = tuple(address_row[field] for field in ADDRESS_FIELDS)
        require(
            address_row["raw_key"] not in pending_by_key or pending_by_key[address_row["raw_key"]] == address_values,
            "raw_address_collision",
        )
        pending_by_key[address_row["raw_key"]] = address_values
    known = await connection.fetch(
        "SELECT raw_key," + fields + " FROM " + stage.relation("addresses") + " WHERE raw_key=ANY($1::text[])",
        list(pending_by_key),
    )
    for address_row in known:
        require(
            pending_by_key.pop(address_row["raw_key"]) == tuple(address_row[field] for field in ADDRESS_FIELDS),
            "raw_address_collision",
        )
    if not pending_by_key:
        return None
    address_values = list(pending_by_key.values())
    canonicalizer = getattr(native, "canonicalize_address_keys_batch", None) or native.canonicalize_batch
    canonical = await drain_operation(asyncio.to_thread(canonicalizer, address_values), preserve_cancellation=True)
    require(len(canonical) == len(pending_by_key), "canonical_count")
    address_records = _valid_canonical_address_records(pending_by_key, canonical)
    identities_by_key = {}
    for address_record in address_records:
        key, identity = address_record[-2:]
        require(key not in identities_by_key or identities_by_key[key] == identity, "canonical_collision")
        identities_by_key[key] = identity
    existing = await connection.fetch(
        "SELECT address_key,canonical_identity FROM "
        + stage.relation("addresses")
        + " WHERE address_key=ANY($1::uuid[])",
        list(identities_by_key),
    )
    require(
        all(
            identities_by_key[address_row["address_key"]] == address_row["canonical_identity"]
            for address_row in existing
        ),
        "canonical_collision",
    )
    return address_records


_CANONICAL_PAGE_LIMIT = 4000
_CANONICAL_DISTINCT_PAGE_LIMIT = 32768
_CANONICAL_MAX_BYTES = 8 * 1024**2


async def _finalize_stage_table(connection, stage, kind):
    """Build any deferred primary key or secondary index after bulk load, then analyze."""
    relation = stage.relation(kind)
    has_deferred_index = kind in stage.deferred_indexes
    if has_deferred_index:
        await connection.execute("ALTER TABLE " + relation + " ADD PRIMARY KEY(" + _STAGE_PRIMARY_KEYS[kind] + ")")
        if kind in HYPEREDGE_UNIQUE_CONSTRAINTS:
            await connection.execute(
                "ALTER TABLE " + relation + " ADD UNIQUE(" + HYPEREDGE_UNIQUE_CONSTRAINTS[kind] + ")"
            )
        if kind == "addresses":
            await connection.execute("CREATE INDEX ON " + relation + "(address_key)")
        stage.deferred_indexes.discard(kind)
    if has_deferred_index or kind != "pairs":
        await connection.execute("ANALYZE " + relation)


@asynccontextmanager
async def _temp_tables_savepoint(connection, table_names):
    """Own temporary helper tables inside a savepoint so aborted queries roll back cleanly."""
    transaction = connection.transaction() if hasattr(connection, "transaction") else None
    if transaction is not None:
        await drain_operation(transaction.start(), preserve_cancellation=True)
    try:
        yield
        for table_name in reversed(tuple(table_names)):
            await drain_operation(
                connection.execute("DROP TABLE IF EXISTS pg_temp." + _identifier(table_name)),
                preserve_cancellation=True,
            )
        if transaction is not None:
            await drain_operation(transaction.commit(), preserve_cancellation=True)
    except BaseException:
        if transaction is not None:
            try:
                await drain_operation(transaction.rollback(), preserve_cancellation=False)
            except BaseException:
                if hasattr(connection, "terminate"):
                    connection.terminate()
        else:
            for table_name in reversed(tuple(table_names)):
                await drain_operation(
                    connection.execute("DROP TABLE IF EXISTS pg_temp." + _identifier(table_name)),
                    preserve_cancellation=True,
                )
        raise


@asynccontextmanager
async def _distinct_location_addresses_table(connection, stage):
    """Materialize distinct Location address tuples and verify raw SHA-256 uniqueness once in SQL."""
    fields = ",".join(ADDRESS_FIELDS)
    prefixed_fields = ",".join("distinct_addr." + field for field in ADDRESS_FIELDS)
    table_name = "fhir_typed_raw_addr_" + uuid4().hex
    relation = "pg_temp." + _identifier(table_name)
    ddl_fields = ",".join(field + " text" for field in ADDRESS_FIELDS)
    async with _temp_tables_savepoint(connection, (table_name,)):
        await connection.execute(
            "CREATE TEMP TABLE "
            + _identifier(table_name)
            + '(seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,raw_key text COLLATE "C" NOT NULL,'
            + ddl_fields
            + ") ON COMMIT DROP"
        )
        await connection.execute(
            "INSERT INTO "
            + relation
            + "(raw_key,"
            + fields
            + ") SELECT "
            + _raw_key("distinct_addr.")
            + ","
            + prefixed_fields
            + " FROM (SELECT DISTINCT "
            + fields
            + " FROM "
            + stage.relation("cells")
            + " WHERE resource_type='Location') distinct_addr ORDER BY 1"
        )
        has_collision = await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM " + relation + " GROUP BY raw_key HAVING count(*)>1)"
        )
        require(not has_collision, "raw_address_collision")
        yield relation


async def _canonicalize_distinct_batch(batch_rows):
    """Canonicalize one bounded batch of distinct raw Location address tuples."""
    import ptg2_address_canon as native

    pending_by_key = {
        address_row["raw_key"]: tuple(address_row[field] for field in ADDRESS_FIELDS) for address_row in batch_rows
    }
    canonicalizer = getattr(native, "canonicalize_address_keys_batch", None) or native.canonicalize_batch
    canonical_batch = await drain_operation(
        asyncio.to_thread(canonicalizer, list(pending_by_key.values())),
        preserve_cancellation=True,
    )
    require(len(canonical_batch) == len(pending_by_key), "canonical_count")
    return _valid_canonical_address_records(pending_by_key, canonical_batch)


async def _canonicalize_distinct(connection, stage):
    """Canonicalize deduplicated Location address tuples in bounded bulk batches."""
    fields = ",".join(ADDRESS_FIELDS)
    async with _distinct_location_addresses_table(connection, stage) as raw_relation:
        bounded_query = (
            "WITH page AS MATERIALIZED (SELECT seq,raw_key,"
            + fields
            + " FROM "
            + raw_relation
            + " WHERE seq>$1 ORDER BY seq LIMIT $2), bounds AS MATERIALIZED ("
            + "SELECT count(*)::integer AS page_count,"
            + "coalesce(sum(octet_length(record_send(page))),0)::bigint AS page_bytes FROM page"
            + ") SELECT page_count,page_bytes,page.* FROM bounds LEFT JOIN LATERAL ("
            + f"SELECT * FROM page WHERE page_bytes<={_CANONICAL_MAX_BYTES} OFFSET 0"
            + ") page ON true ORDER BY page.seq"
        )
        after_seq, limit = 0, _CANONICAL_DISTINCT_PAGE_LIMIT
        while True:
            address_rows = await connection.fetch(bounded_query, after_seq, limit)
            page_count, page_bytes = address_rows[0]["page_count"], address_rows[0]["page_bytes"]
            if page_count == 0:
                break
            if page_bytes > _CANONICAL_MAX_BYTES:
                require(limit > 1, "canonical_bounds")
                limit = max(1, limit // 2)
                continue
            after_seq = address_rows[-1]["seq"]
            if limit < _CANONICAL_DISTINCT_PAGE_LIMIT and page_bytes <= (_CANONICAL_MAX_BYTES * 3) // 8:
                limit = min(_CANONICAL_DISTINCT_PAGE_LIMIT, limit * 2)
            address_records = await _canonicalize_distinct_batch(address_rows)
            if not address_records:
                continue
            copied = await drain_operation(
                connection.copy_records_to_table(
                    stage.names["addresses"], schema_name=stage.schema_name, records=address_records
                ),
                preserve_cancellation=True,
            )
            require(copied == "COPY " + str(len(address_records)), "canonical_copy")
    has_identity_collision = await connection.fetchval(
        "SELECT EXISTS(SELECT 1 FROM "
        + stage.relation("addresses")
        + " GROUP BY address_key HAVING min(canonical_identity)<>max(canonical_identity))"
    )
    require(not has_identity_collision, "canonical_collision")


async def _canonicalize(connection, stage, *, checker=False):
    """Canonicalize bounded location pages while refusing raw-key and full-identity collisions."""
    if not checker:
        await _canonicalize_distinct(connection, stage)
        return

    fields = ",".join(ADDRESS_FIELDS)
    page_select = (
        "SELECT resource_id,"
        + _raw_key()
        + " AS raw_key,"
        + fields
        + " FROM "
        + stage.relation("cells")
        + " WHERE resource_type='Location' AND resource_id>$1 ORDER BY resource_id LIMIT $2"
    )
    bounded_query = (
        "WITH page AS MATERIALIZED ("
        + page_select
        + "), bounds AS MATERIALIZED ("
        + "SELECT count(*)::integer AS page_count,"
        + "coalesce(sum(octet_length(record_send(page))),0)::bigint AS page_bytes FROM page"
        + ") SELECT page_count,page_bytes,page.* FROM bounds LEFT JOIN LATERAL ("
        + f"SELECT * FROM page WHERE page_bytes<={_CANONICAL_MAX_BYTES} OFFSET 0"
        + ") page ON true ORDER BY page.resource_id"
    )
    after, limit = "", _CANONICAL_PAGE_LIMIT
    while True:
        address_rows = await connection.fetch(bounded_query, after, limit)
        page_count, page_bytes = address_rows[0]["page_count"], address_rows[0]["page_bytes"]
        if page_count == 0:
            break
        if page_bytes > _CANONICAL_MAX_BYTES:
            require(limit > 1, "canonical_bounds")
            limit = max(1, limit // 2)
            continue
        after = address_rows[-1]["resource_id"]
        if limit < _CANONICAL_PAGE_LIMIT and page_bytes <= (_CANONICAL_MAX_BYTES * 3) // 8:
            limit = min(_CANONICAL_PAGE_LIMIT, limit * 2)
        address_records = await _canonical_address_records(connection, stage, address_rows, fields)
        if address_records is None:
            continue
        copied = await drain_operation(
            connection.copy_records_to_table(
                stage.names["addresses"], schema_name=stage.schema_name, records=address_records
            ),
            preserve_cancellation=True,
        )
        require(copied == "COPY " + str(len(address_records)), "canonical_copy")


def _bind_sql_relations(sql_template, relation_by_kind):
    for kind, relation in relation_by_kind.items():
        placeholder = "{" + kind + "}"
        if placeholder in sql_template:
            sql_template = sql_template.replace(placeholder, relation)
    return sql_template


@asynccontextmanager
async def _pair_lookup_tables(connection, stage):
    """Materialize indexed subject, network, and street-location lookup tables once per graph."""
    suffix = uuid4().hex
    lookup_name_by_kind = {
        "subjects": "fhir_typed_subjects_" + suffix,
        "networks": "fhir_typed_networks_" + suffix,
        "locations": "fhir_typed_locations_" + suffix,
    }
    lookup_relation_by_kind = {kind: "pg_temp." + _identifier(name) for kind, name in lookup_name_by_kind.items()}
    stage_and_lookup_by_kind = {
        "cells": stage.relation("cells"),
        "addresses": stage.relation("addresses"),
        **lookup_relation_by_kind,
    }
    lookup_specs = (
        ("subjects", SUBJECT_LOOKUP_DDL, SUBJECT_LOOKUP_INSERT_SQL),
        ("networks", NETWORK_LOOKUP_DDL, NETWORK_LOOKUP_INSERT_SQL),
        ("locations", LOCATION_LOOKUP_DDL, LOCATION_LOOKUP_INSERT_SQL),
    )
    async with _temp_tables_savepoint(connection, tuple(lookup_name_by_kind.values())):
        for kind, ddl, insert_sql in lookup_specs:
            await connection.execute(
                "CREATE TEMP TABLE " + _identifier(lookup_name_by_kind[kind]) + "(" + ddl + ") ON COMMIT DROP"
            )
            await connection.execute(_bind_sql_relations(insert_sql, stage_and_lookup_by_kind))
            await connection.execute("ANALYZE " + lookup_relation_by_kind[kind])
        yield lookup_relation_by_kind


_NATIVE_PAIR_TARGET = 250_000
_NATIVE_ROLE_INITIAL_LIMIT = 1024
_NATIVE_ROLE_MIN_LIMIT = 256


def _native_pair_producer_cls():
    try:
        import ptg2_address_canon as native
    except ImportError:
        return None
    return getattr(native, "TypedPairProducer", None)


def _next_native_role_limit(page_limit, pair_count):
    if pair_count <= 0:
        return min(PAIR_BULK_ROLE_PAGE_SIZE, page_limit * 2)
    if pair_count > _NATIVE_PAIR_TARGET:
        scaled = (page_limit * _NATIVE_PAIR_TARGET) // pair_count
        return max(_NATIVE_ROLE_MIN_LIMIT, min(page_limit, scaled))
    if pair_count < _NATIVE_PAIR_TARGET // 2 and page_limit < PAIR_BULK_ROLE_PAGE_SIZE:
        return min(PAIR_BULK_ROLE_PAGE_SIZE, page_limit * 2)
    return page_limit


async def _has_pair_producer_inputs(connection, stage, producer, *, plan_tiers):
    relations_by_kind = {"cells": stage.relation("cells"), "addresses": stage.relation("addresses")}
    await copy_from_query_to_consumer(
        connection,
        _bind_sql_relations(SUBJECT_STREAM_SQL, relations_by_kind),
        consume=producer.feed_subjects_copy_bytes,
    )
    if producer.finish_subjects() == 0:
        return False
    await copy_from_query_to_consumer(
        connection,
        _bind_sql_relations(NETWORK_STREAM_SQL, relations_by_kind),
        consume=producer.feed_networks_copy_bytes,
    )
    if producer.finish_networks() == 0 and not plan_tiers:
        return False
    await copy_from_query_to_consumer(
        connection,
        _bind_sql_relations(LOCATION_STREAM_SQL, relations_by_kind),
        consume=producer.feed_locations_copy_bytes,
    )
    return producer.finish_locations() > 0


async def _copy_native_pair_batches(connection, stage, producer):
    producer.finish_roles()
    chunk_pairs = 0
    while True:
        copy_bytes, pair_count = await drain_operation(
            asyncio.to_thread(producer.next_pair_batch_copy_bytes, _NATIVE_PAIR_TARGET),
            preserve_cancellation=True,
        )
        if not pair_count:
            return chunk_pairs
        copied = await drain_operation(
            connection.copy_to_table(
                stage.names["pairs"],
                schema_name=stage.schema_name,
                columns=PAIR_COLUMNS,
                source=copy_bytes_chunks(copy_bytes),
                format="binary",
            ),
            preserve_cancellation=True,
        )
        require(copied == "COPY " + str(pair_count), "pair_copy_count")
        chunk_pairs += pair_count


async def _produce_pairs_native(connection, stage, origin, as_of, *, plan_tiers, producer_cls):
    """Stream subjects, networks, locations, and roles through Rust into PK-ordered `source_pairs`."""
    producer = producer_cls(origin.source_uri.rstrip("/"), plan_tiers)
    if not await _has_pair_producer_inputs(connection, stage, producer, plan_tiers=plan_tiers):
        return
    cells_relation = stage.relation("cells")
    boundary = (
        "SELECT max(resource_id) FROM (SELECT resource_id FROM "
        + cells_relation
        + " WHERE resource_type=$1 AND resource_id>$2 ORDER BY resource_id LIMIT $3) page"
    )
    role_stream = _bind_sql_relations(ROLE_STREAM_SQL, {"cells": cells_relation})
    for resource_type in ("OrganizationAffiliation", "PractitionerRole"):
        after, page_limit = "", _NATIVE_ROLE_INITIAL_LIMIT
        while True:
            last_id = await connection.fetchval(boundary, resource_type, after, page_limit)
            if last_id is None:
                break
            producer.reset_chunk()
            await copy_from_query_to_consumer(
                connection,
                role_stream,
                resource_type,
                as_of,
                after,
                last_id,
                consume=producer.feed_roles_copy_bytes,
            )
            chunk_pairs = await _copy_native_pair_batches(connection, stage, producer)
            after = last_id
            page_limit = _next_native_role_limit(page_limit, chunk_pairs)


async def _produce_pairs(connection, stage, origin, as_of, *, plan_tiers=False):
    """Populate `source_pairs` in bounded role pages via Rust binary COPY or pre-materialized SQL lookups."""
    producer_cls = _native_pair_producer_cls()
    if producer_cls is not None and isinstance(connection, asyncpg.Connection):
        await _produce_pairs_native(connection, stage, origin, as_of, plan_tiers=plan_tiers, producer_cls=producer_cls)
        return
    template = PRODUCER_PLAN_TIER_PAIR_SQL if plan_tiers else PRODUCER_PAIR_SQL
    arguments = (origin.source_uri.rstrip("/"), as_of)
    boundary = (
        "SELECT max(resource_id) FROM (SELECT resource_id FROM "
        + stage.relation("cells")
        + " WHERE resource_type=$1 AND resource_id>$2 ORDER BY resource_id LIMIT $3) page"
    )
    async with _pair_lookup_tables(connection, stage) as lookup_relation_by_kind:
        query = _bind_sql_relations(template, {"cells": stage.relation("cells"), **lookup_relation_by_kind})
        insert = "INSERT INTO " + stage.relation("pairs") + " " + query
        for resource_type in ("OrganizationAffiliation", "PractitionerRole"):
            after, page_index = "", 0
            while True:
                page_limit = PAIR_ROLE_PAGE_SIZE if page_index < 2 else PAIR_BULK_ROLE_PAGE_SIZE
                last_id = await connection.fetchval(boundary, resource_type, after, page_limit)
                if last_id is None:
                    break
                await connection.execute(insert, *arguments, resource_type, after, resource_type, last_id)
                after = last_id
                page_index += 1


async def _pairs(connection, stage, origin, as_of, *, checker=False, plan_tiers=False):
    if "roles" in stage.names:
        if checker:
            await check_hyperedges_in_replay(connection, stage, plan_tiers=plan_tiers)
        else:
            await produce_stage_hyperedges(connection, stage, origin, as_of, plan_tiers=plan_tiers)
        return
    if not checker:
        await _produce_pairs(connection, stage, origin, as_of, plan_tiers=plan_tiers)
        return
    query = PLAN_TIER_CHECKER_PAIR_SQL if plan_tiers else CHECKER_PAIR_SQL
    for name in ("cells", "addresses", "checks"):
        if "{" + name + "}" in query:
            query = query.replace("{" + name + "}", stage.relation(name))
    boundary = (
        "SELECT max(resource_id) FROM (SELECT resource_id FROM "
        + stage.relation("cells")
        + f" WHERE resource_type=$1 AND resource_id>$2 ORDER BY resource_id LIMIT {PAIR_ROLE_PAGE_SIZE}) page"
    )
    insert = "INSERT INTO " + stage.relation("pairs") + " " + query
    for resource_type in ("OrganizationAffiliation", "PractitionerRole"):
        after = ""
        while (last_id := await connection.fetchval(boundary, resource_type, after)) is not None:
            await connection.execute(insert, resource_type, after, resource_type, last_id)
            after = last_id


async def _same_rows(connection, left, right, columns, keys):
    join = " AND ".join("a." + key + "=b." + key for key in keys)
    compare = (
        "ROW("
        + ",".join("a." + field for field in columns)
        + ") IS DISTINCT FROM ROW("
        + ",".join("b." + field for field in columns)
        + ")"
    )
    query = (
        "SELECT NOT EXISTS(SELECT FROM "
        + left
        + " a LEFT JOIN LATERAL (SELECT * FROM "
        + right
        + " b WHERE "
        + join
        + " OFFSET 0) b ON true WHERE b."
        + keys[0]
        + " IS NULL OR "
        + compare
        + ") AND NOT EXISTS(SELECT FROM "
        + right
        + " b WHERE NOT EXISTS(SELECT FROM "
        + left
        + " a WHERE "
        + join
        + " OFFSET 0))"
    )
    require(await connection.fetchval(query), "raw_graph_differs")


async def _verify_flat_against_factored_replay(connection, stage, replay):
    """Check each stored flat key against its independently derived factors without expanding their product."""
    expected = await hyperedge_pair_counts(connection, replay)
    require(expected["rows"] == stage.document["counts"]["pair_rows"], "raw_graph_differs")
    # All flat keys are unique. Containment and equal cardinality also rule out missing keys.
    matches = await connection.fetchval(f"""
        WITH net_members AS MATERIALIZED (
          SELECT ns.network_set_id,n.network_source_key,e.mult
          FROM {replay.relation("network_sets")} ns
          CROSS JOIN LATERAL unnest(ns.network_seqs,ns.network_multiplicities) AS e(seq,mult)
          JOIN {replay.relation("networks")} n ON n.network_seq=e.seq
        ),
        loc_members AS MATERIALIZED (
          SELECT ls.location_set_id,l.location_resource_id,l.location_id,l.address_key,l.canonical_identity,e.mult
          FROM {replay.relation("location_sets")} ls
          CROSS JOIN LATERAL unnest(ls.location_seqs,ls.location_multiplicities) AS e(seq,mult)
          JOIN {replay.relation("locations")} l ON l.location_seq=e.seq
        )
        SELECT NOT EXISTS (
          SELECT FROM {stage.relation("pairs")} p
          LEFT JOIN {replay.relation("roles")} r ON r.resource_id=p.resource_id
            AND r.is_affiliation=(p.resource_type='OrganizationAffiliation')
          LEFT JOIN net_members nm ON (nm.network_set_id,nm.network_source_key)=(r.network_set_id,p.network_source_key)
          LEFT JOIN loc_members lm ON (lm.location_set_id,lm.location_resource_id)=(r.location_set_id,p.location_resource_id)
          WHERE (p.resource_type,p.provider_system,p.provider_id,p.location_id,p.address_key,
            p.canonical_identity,p.evidence_basis,p.reference_rows) IS DISTINCT FROM
            (CASE WHEN r.is_affiliation THEN 'OrganizationAffiliation' ELSE 'PractitionerRole' END,
             'npi',r.provider_id,lm.location_id,lm.address_key,lm.canonical_identity,
             CASE WHEN r.is_affiliation THEN 'affiliation_network_participant_location' ELSE 'role_network_direct_location' END,
             nm.mult * lm.mult))""")
    require(matches, "raw_graph_differs")


async def _verify_replay_outputs(connection, stage, replay, origin, as_of, *, has_plan_tiers):
    """Compare stage pair or hyperedge tables against an independently populated replay."""
    if "roles" in stage.names and "roles" not in replay.names:
        await check_hyperedges_in_replay(connection, replay, plan_tiers=has_plan_tiers, compare_to=stage)
        return
    await _pairs(
        connection,
        replay,
        origin,
        as_of,
        checker=True,
        **({"plan_tiers": True} if has_plan_tiers else {}),
    )
    if "roles" in stage.names:
        for kind in HYPEREDGE_KINDS:
            await _same_rows(
                connection, stage.relation(kind), replay.relation(kind), HYPEREDGE_COLUMNS[kind], HYPEREDGE_KEYS[kind]
            )
    elif "roles" in replay.names:
        await _verify_flat_against_factored_replay(connection, stage, replay)
    else:
        await _same_rows(
            connection,
            stage.relation("pairs"),
            replay.relation("pairs"),
            PAIR_COLUMNS,
            ("resource_type", "resource_id", "network_source_key", "location_resource_id"),
        )


async def _verify_in_replay(source_export, connection, stage, replay, source_profile, reviewed_origin, as_of):
    """Independently re-project Source rows in `replay` and verify exact parity with `stage`."""
    origin = source_origin(reviewed_origin)
    has_plan_tiers = stage.document["contract"] == PLAN_TIER_CONTRACT
    cell_policy = _TypedCellPolicy(
        has_plan_tiers=has_plan_tiers,
        has_primary_org_fallback=stage.document.get("affiliation_subject_policy") == AFFILIATION_SUBJECT_POLICY,
        has_role_npi_policy=stage.document.get("role_npi_policy") == ROLE_NPI_POLICY,
    )
    total = await _consume_with_policy(
        source_export,
        connection,
        replay,
        source_profile,
        reviewed_origin,
        checker=True,
        as_of=as_of,
        cell_policy=cell_policy,
    )
    await _canonicalize(connection, replay, checker=True)
    if "cells" not in stage.names:
        from process.network_fhir_typed_streaming_capture import verify_v7_in_replay

        await verify_v7_in_replay(connection, stage, replay, origin=origin, as_of=as_of, has_plan_tiers=has_plan_tiers)
        return total
    await _same_rows(
        connection, stage.relation("cells"), replay.relation("cells"), CELL_COLUMNS, ("resource_type", "resource_id")
    )
    await _same_rows(
        connection,
        stage.relation("addresses"),
        replay.relation("addresses"),
        ("raw_key", *ADDRESS_FIELDS, "address_key", "canonical_identity"),
        ("raw_key",),
    )
    await _verify_replay_outputs(connection, stage, replay, origin, as_of, has_plan_tiers=has_plan_tiers)
    return total


async def verify_typed_source_graph(
    source_export, connection, stage, *, source_profile, reviewed_origin, membership_as_of, replay_stage=None
):
    """Check a graph's scope; a replay workspace also reprojects original Source and compares multiplicities."""
    stage.require_ready(complete=False)
    as_of = policy_date(membership_as_of)
    document = validate_graph_document(stage.document)
    require(
        source_origin(document["origin"]) == source_origin(reviewed_origin)
        and document["membership_as_of"] == membership_as_of,
        "verification_scope",
    )
    if replay_stage is None:
        # A capture names an immutable published dataset and was validated when produced; re-deriving it adds nothing.
        stage.checked = True
        return document["counts"]["source_rows"]
    replay_stage.require_ready(complete=False)
    require(replay_stage.schema_name == "pg_temp" and "checks" in replay_stage.names, "replay_workspace")
    require(document["contract"] != PLAN_TIER_CONTRACT or "plans" in replay_stage.names, "plan_tier_replay_workspace")
    await _empty_tables(connection, replay_stage)
    total = await _verify_in_replay(
        source_export, connection, stage, replay_stage, source_profile, reviewed_origin, as_of
    )
    cells_stage = replay_stage if "cells" not in stage.names else stage
    require(
        document["counts"] == await _counts(connection, stage, total, cells_stage=cells_stage), "verification_counts"
    )
    stage.checked = True
    return total


async def _empty_tables(connection, stage):
    for kind in stage.names:
        require(
            await connection.fetchval("SELECT NOT EXISTS(SELECT FROM " + stage.relation(kind) + ")"),
            "restart_from_zero",
        )


async def _counts(connection, stage, total, *, cells_stage=None):
    pair_counts = (
        await hyperedge_pair_counts(connection, stage)
        if "roles" in stage.names
        else await connection.fetchrow(
            "SELECT count(*)::bigint rows,coalesce(sum(reference_rows),0)::bigint refs FROM " + stage.relation("pairs")
        )
    )
    cell_source = stage if cells_stage is None else cells_stage
    cell_counts = await connection.fetchrow(
        "SELECT count(*)::bigint AS projected_rows,"
        "count(*) FILTER (WHERE resource_type IN ('PractitionerRole','OrganizationAffiliation') "
        "AND cardinality(network_refs)=0)::bigint AS provider_only_roles FROM " + cell_source.relation("cells")
    )
    return {
        "source_rows": total,
        "projected_rows": cell_counts["projected_rows"],
        "pair_rows": pair_counts["rows"],
        "reference_rows": pair_counts["refs"],
        "provider_only_roles": cell_counts["provider_only_roles"],
    }


async def produce_typed_source_graph(
    source_export, connection, stage, *, source_profile, reviewed_origin, membership_as_of
):
    """Populate isolated graph tables and record complete content accounting."""
    from process.uhc_provider_file_source_identity import UHC_PROVIDER_FILE_SOURCE_ID

    origin, as_of = source_origin(reviewed_origin), policy_date(membership_as_of)
    has_plan_tiers = origin.source_id == UHC_PROVIDER_FILE_SOURCE_ID
    cell_policy = _TypedCellPolicy(
        has_plan_tiers=has_plan_tiers,
        has_primary_org_fallback=uses_primary_organization_affiliation(origin.source_id),
        has_role_npi_policy=uses_role_npi_policy(origin.source_id),
    )
    require(is_profile_header_schema(source_profile, origin), "source_profile")
    stage.require_ready(complete=False)
    await _empty_tables(connection, stage)
    total = await _consume_with_policy(
        source_export,
        connection,
        stage,
        source_profile,
        reviewed_origin,
        checker=False,
        as_of=as_of,
        cell_policy=cell_policy,
    )
    await _finalize_stage_table(connection, stage, "cells")
    await _canonicalize(connection, stage)
    await _finalize_stage_table(connection, stage, "addresses")
    await _pairs(connection, stage, origin, as_of, **({"plan_tiers": True} if has_plan_tiers else {}))
    for kind in HYPEREDGE_KINDS if "roles" in stage.names else ("pairs",):
        await _finalize_stage_table(connection, stage, kind)
    counts = await _counts(connection, stage, total)
    role_npi_policy = ROLE_NPI_POLICY if cell_policy.has_role_npi_policy else None
    affiliation_subject_policy = AFFILIATION_SUBJECT_POLICY if cell_policy.has_primary_org_fallback else None
    stage.document = graph_document(
        reviewed_origin,
        membership_as_of,
        counts,
        plan_tiers=has_plan_tiers,
        role_npi_policy=role_npi_policy,
        affiliation_subject_policy=affiliation_subject_policy,
        address_ruleset=capture_address_ruleset(origin.source_id),
    )
    return stage.document


@asynccontextmanager
async def typed_source_graph(source_export, connection, *, source_profile, reviewed_origin, membership_as_of):
    """Produce and independently verify one transient Source graph; failed/lost scopes restart at zero."""
    async with _workspace(connection, factored=False) as stage:
        document = await produce_typed_source_graph(
            source_export,
            connection,
            stage,
            source_profile=source_profile,
            reviewed_origin=reviewed_origin,
            membership_as_of=membership_as_of,
        )
        require(
            await verify_typed_source_graph(
                source_export,
                connection,
                stage,
                source_profile=source_profile,
                reviewed_origin=reviewed_origin,
                membership_as_of=membership_as_of,
            )
            == document["counts"]["source_rows"],
            "source_counts",
        )
        stage.checked = True
        stage.require_ready()
        yield stage
