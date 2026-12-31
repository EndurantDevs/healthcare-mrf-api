# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""NUCC native handoff recording, completion, validation, cleanup, and reconciliation."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.dialects import postgresql

from db import models
from process import entity_address_snapshot_receipt as catalog_identity
from process.reference_family_result_generation import (
    _nucc_attempt,
    _nucc_result_authority,
    _precreate_nucc_attempt,
    _publish_nucc_handoff_generation,
    _require_nucc_handoff_fields,
    _require_nucc_precreated_handoff_binding,
    _require_nucc_precreated_stage,
    read_reference_family_result_generation_authority,
)

from .catalog_utils import _canonical_json, _quoted, _require_transaction, _schema_name
from .compat import archive_attr, archive_override
from .models import (
    NUCC_ABANDONMENT_CONTRACT,
    NUCC_CLEANUP_CONTRACT,
    NUCC_HANDOFF_CONTRACT,
    NUCC_HANDOFF_PHASE,
    NUCC_IMMUTABLE_HANDOFF_CONTRACT,
    NUCC_IMMUTABLE_PUBLICATION_CONTRACT,
    NUCC_PUBLICATION_CONTRACT,
    ReferenceFamilyArchiveError,
)
from .source_capture import _native_model_copy_driver, native_copy_record_batch
from .stage_ownership import _validate_nucc_table_set, model_family_roles


async def _require_nucc_native_columns(session: Any, relation_oid: int) -> None:
    """Compare the actual native candidate to the fixed model, without custom defaults."""
    type_name_by_ddl = {"INTEGER": "integer", "VARCHAR": "character varying", "TEXT": "text"}
    expected_columns = [
        (column.name, type_name_by_ddl[str(column.type.compile(dialect=postgresql.dialect()))], not column.nullable)
        for column in models.NUCCTaxonomy.__table__.columns
    ]
    columns = await catalog_identity._catalog_columns(session, relation_oid)
    if [(column["attname"], column["type"], column["attnotnull"]) for column in columns] != expected_columns or any(
        column["attgenerated"] or column["attidentity"] or column["default_expression"] for column in columns
    ):
        raise ReferenceFamilyArchiveError("NUCC native candidate columns differ")


async def rename_nucc_published_indexes(
    session: Any,
    *,
    schema_name: str,
    expected_relation_oid: Any = None,
) -> None:
    """Free attempt index names using native named DDL; old address arguments are opaque."""
    uuid4_fn = archive_override("uuid4", uuid4)
    _require_transaction(session)
    schema = _schema_name(schema_name)
    indexes = (
        await session.execute(
            text(
                "SELECT index_relation.relname FROM pg_catalog.pg_index index_entry "
                "JOIN pg_catalog.pg_class index_relation ON index_relation.oid=index_entry.indexrelid "
                "WHERE index_entry.indrelid=to_regclass(:relation) ORDER BY index_relation.relname"
            ),
            {"relation": f'{_quoted(schema)}."nucc_taxonomy"'},
        )
    ).all()
    if not 1 <= len(indexes) <= 16:
        raise ReferenceFamilyArchiveError("NUCC published index inventory differs")
    suffix = uuid4_fn().hex
    for position, (name,) in enumerate(indexes):
        await session.execute(
            text(f"ALTER INDEX {_quoted(schema)}.{_quoted(name)} RENAME TO {_quoted(f'nucc_idx_{suffix}_{position}')}")
        )


def nucc_native_digest(value: Any) -> str:
    """Hash bounded native control metadata with the existing canonical JSON encoding."""
    encoded = _canonical_json(value)
    if len(encoded) > 131_072:
        raise ReferenceFamilyArchiveError("NUCC native metadata exceeds its bound")
    return hashlib.sha256(encoded).hexdigest()


async def is_nucc_native_handoff_required(session: Any, *, schema_name: str) -> bool:
    """Route the fixed partitioned serving name through its atomic publisher path."""
    _require_transaction(session)
    kind = await session.scalar(
        text("SELECT relkind::text FROM pg_catalog.pg_class WHERE oid=to_regclass(:relation)"),
        {"relation": f'{_quoted(_schema_name(schema_name))}."nucc_taxonomy"'},
    )
    if kind not in (None, "r", "p"):
        raise ReferenceFamilyArchiveError("NUCC serving relation kind differs")
    return kind == "p"


async def bind_nucc_native_attempt(session: Any, ctx: dict[str, Any], *, schema_name: str) -> Any:
    """Record logical predecessor provenance before creating an isolated attempt."""
    is_required_fn = archive_override("is_nucc_native_handoff_required", is_nucc_native_handoff_required)
    read_authority_fn = archive_override(
        "read_reference_family_result_generation_authority", read_reference_family_result_generation_authority
    )
    precreate_attempt_fn = archive_override("_precreate_nucc_attempt", _precreate_nucc_attempt)
    if not await is_required_fn(session, schema_name=schema_name):
        return None
    run_id, attempt_id, started, suffix = _nucc_attempt(ctx)
    authority = await read_authority_fn(session, importer_id="nucc", schema_name=schema_name, lock=False)
    from process.reference_family_result_generation import require_nucc_native_predecessor_storage

    storage = await require_nucc_native_predecessor_storage(session, schema_name=schema_name)
    relation = storage["child"] if storage is not None and "child" in storage else (schema_name, "nucc_taxonomy")
    if authority.serving_generation is None or authority.relations != (relation,):
        raise ReferenceFamilyArchiveError("NUCC native predecessor is untracked or its selected child changed")
    ctx["import_date"] = suffix
    ctx.setdefault("context", {})["nucc_native_predecessor"] = authority.as_dict()
    stage = await precreate_attempt_fn(
        session, schema_name, run_id, attempt_id, started, suffix, incumbent=authority.as_dict()
    )
    ctx["context"]["nucc_native_stage"] = stage
    return stage


async def copy_nucc_native_batch(
    session: Any,
    stage_receipt: Mapping[str, Any],
    stage_model: Any,
    rows: list[Mapping[str, Any]],
) -> int:
    """Authenticate the durable precreated heap before one bounded native COPY."""
    require_precreated_fn = archive_override("_require_nucc_precreated_stage", _require_nucc_precreated_stage)
    copy_batch_fn = archive_override("native_copy_record_batch", native_copy_record_batch)
    await require_precreated_fn(session, stage_receipt)
    if stage_model.__tablename__ != stage_receipt["stage"]["table_name"]:
        raise ReferenceFamilyArchiveError("NUCC native COPY model differs")
    columns = tuple(models.NUCCTaxonomy.__table__.columns.keys())
    return await copy_batch_fn(
        session,
        stage_model,
        schema_name=stage_receipt["schema_name"],
        table_name=stage_receipt["stage"]["table_name"],
        columns=columns,
        records=[tuple(row.get(name) for name in columns) for row in rows],
    )


def validate_nucc_native_handoff(handoff_by_field: Any) -> dict[str, Any]:
    """Decode current named or unchanged historical receipts without physical authority."""
    validate_relation_fn = archive_attr("_validate_nucc_native_relation")
    _require_nucc_handoff_fields(handoff_by_field)
    if len(_canonical_json(handoff_by_field)) > 131072:
        raise ReferenceFamilyArchiveError("NUCC native handoff metadata exceeds its bound")
    handoff = json.loads(_canonical_json(handoff_by_field))
    _run, _attempt, _started, suffix = _nucc_attempt(
        {
            "control_run_id": handoff["run_id"],
            "context": {
                "_control_attempt_id": handoff["attempt_id"],
                "_control_attempt_started_at": handoff["attempt_started_at"],
            },
        }
    )
    if (
        handoff["import_date"] != suffix
        or _schema_name(handoff["schema_name"]) != handoff["schema_name"]
        or type(handoff["node_id"]) is not str
        or not 0 < len(handoff["node_id"]) <= 128
        or type(handoff["row_count"]) is not int
        or not 0 < handoff["row_count"] <= 10_000
        or any(
            type(handoff[key]) is not str or re.fullmatch(r"[0-9a-f]{64}", handoff[key]) is None
            for key in ("source_contract_sha256", "handoff_sha256")
        )
    ):
        raise ReferenceFamilyArchiveError("NUCC native handoff scope differs")
    validate_relation_fn(handoff["stage"], suffix)
    if ("database_oid" in handoff) != ("relation_oid" in handoff["stage"]):
        raise ReferenceFamilyArchiveError("NUCC native handoff edition differs")
    is_immutable = handoff["contract"] == NUCC_IMMUTABLE_HANDOFF_CONTRACT
    authority = _nucc_result_authority(
        handoff["incumbent"], allow_untracked=is_immutable, declared_schema=handoff["schema_name"]
    )
    if authority.relations is not None:
        relation = authority.relations[0]
        if (
            relation != (handoff["schema_name"], "nucc_taxonomy")
            and re.fullmatch(r"reference_family_archive_[0-9a-f]{32}", relation[0]) is None
        ):
            raise ReferenceFamilyArchiveError("NUCC native predecessor location differs")
    if is_immutable:
        _require_nucc_precreated_handoff_binding(handoff)
    if (
        "database_oid" not in handoff
        and nucc_native_digest({key: field_value for key, field_value in handoff.items() if key != "handoff_sha256"})
        != handoff["handoff_sha256"]
    ):
        raise ReferenceFamilyArchiveError("NUCC native handoff digest differs")
    return handoff


@asynccontextmanager
async def _nucc_catalog_search_path(session: Any) -> AsyncGenerator[None]:
    """Keep native index metadata independent of caller schemas without importing another producer."""
    previous = await session.scalar(text("SHOW search_path"))
    await session.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
    try:
        yield
    except BaseException as failure:
        try:
            await session.execute(text("SELECT set_config('search_path',:path,true)"), {"path": previous})
        except Exception:
            raise failure from None
        raise
    else:
        await session.execute(text("SELECT set_config('search_path',:path,true)"), {"path": previous})


async def _nucc_native_stage(session: Any, schema_name: str, table_name: str) -> dict[str, Any]:
    """Observe one fixed-model stage independently of its request or comment."""
    search_path_fn = archive_override("_nucc_catalog_search_path", _nucc_catalog_search_path)
    observe_stage_fn = archive_attr("_observe_nucc_native_stage")
    async with search_path_fn(session):
        return await observe_stage_fn(session, schema_name, table_name)


async def _nucc_locked_attempt(
    session: Any, handoff: Mapping[str, Any], statuses: tuple[str, ...]
) -> Mapping[str, Any]:
    """Hold the actual local run, attempt, database and original source parameters."""
    _require_transaction(session)
    schema = _schema_name(handoff["schema_name"])
    run = (
        (
            await session.execute(
                text(
                    f'SELECT node_id,engine,importer,status,progress,metrics,params,finished_at,error,phase_detail FROM "{schema}".import_run '
                    "WHERE run_id=:run_id AND octet_length(params::text)<=131072 AND octet_length(metrics::text)<=393216 FOR UPDATE NOWAIT"
                ),
                {"run_id": handoff["run_id"]},
            )
        )
        .mappings()
        .one_or_none()
    )
    if (
        run is None
        or run["engine"] != "healthcare-mrf-api"
        or run["importer"] != "nucc"
        or run["status"] not in statuses
        or run["error"] is not None
        or type(run["progress"]) is not dict
        or type(run["params"]) is not dict
        or (run["metrics"] is not None and type(run["metrics"]) is not dict)
        or run["progress"].get("attempt_id") != handoff["attempt_id"]
        or run["progress"].get("attempt_started_at") != handoff["attempt_started_at"]
        or run["params"].get("test")
        or run["params"].get("test_mode")
    ):
        raise ReferenceFamilyArchiveError("NUCC native attempt differs")
    return run


def _nucc_source_contract(handoff: Mapping[str, Any], params: Mapping[str, Any]) -> str:
    """Bind source parameters to the actual worker run and attempt."""
    return nucc_native_digest(
        {key: handoff[key] for key in ("run_id", "attempt_id", "attempt_started_at", "schema_name")}
        | {"params": params}
    )


async def record_nucc_native_handoff(
    session: Any,
    ctx: Mapping[str, Any],
    *,
    schema_name: str,
    stage_model: Any,
    ready: Mapping[str, Any],
) -> dict[str, Any]:
    """Persist the named complete candidate and exact logical attempt/source preimage."""
    locked_attempt_fn = archive_override("_nucc_locked_attempt", _nucc_locked_attempt)
    read_authority_fn = archive_override(
        "read_reference_family_result_generation_authority", read_reference_family_result_generation_authority
    )
    native_stage_fn = archive_override("_nucc_native_stage", _nucc_native_stage)
    run_id, attempt, started, suffix = _nucc_attempt(ctx)
    handoff_by_field: dict[str, Any] = dict(
        contract=NUCC_HANDOFF_CONTRACT,
        run_id=run_id,
        attempt_id=attempt,
        attempt_started_at=started,
        schema_name=_schema_name(schema_name),
        import_date=suffix,
    )
    if ctx["import_date"] != suffix or stage_model.__tablename__ != "nucc_taxonomy_" + suffix:
        raise ReferenceFamilyArchiveError("NUCC native stage attempt differs")
    run = await locked_attempt_fn(session, handoff_by_field, ("running",))
    actual = await read_authority_fn(session, importer_id="nucc", schema_name=schema_name, lock=False)
    if actual != _nucc_result_authority(
        ctx["context"].get("nucc_native_predecessor"), allow_untracked=True, declared_schema=schema_name
    ):
        raise ReferenceFamilyArchiveError("NUCC native predecessor changed")
    handoff_by_field.update(
        node_id=run["node_id"],
        incumbent=actual.as_dict(),
        row_count=ready["row_count"],
        stage=await native_stage_fn(session, schema_name, stage_model.__tablename__),
        source_contract_sha256=_nucc_source_contract(handoff_by_field, run["params"]),
    )
    original = ctx["context"].get("nucc_native_stage")
    if original is not None and original.get("contract") == "nucc-native-stage.v2":
        if (run["metrics"] or {}).get("nucc_native_stage") != original:
            raise ReferenceFamilyArchiveError("NUCC native persisted attempt differs")
        handoff_by_field.update(contract=NUCC_IMMUTABLE_HANDOFF_CONTRACT, precreated_stage=original)
    if tuple(ready["relation"]) != (schema_name, stage_model.__tablename__):
        raise ReferenceFamilyArchiveError("NUCC native indexed stage changed")
    handoff_by_field["handoff_sha256"] = nucc_native_digest(handoff_by_field)
    handoff_by_field = archive_override("validate_nucc_native_handoff", validate_nucc_native_handoff)(handoff_by_field)
    await archive_override("_nucc_record_handoff_run", _nucc_record_handoff_run)(session, handoff_by_field)
    return handoff_by_field


async def _nucc_record_handoff_run(session: Any, handoff: Mapping[str, Any]) -> None:
    """CAS only the exact still-running attempt while retaining all unrelated metrics."""
    changed = await session.scalar(
        text(
            f"UPDATE {_quoted(handoff['schema_name'])}.import_run SET status='finalizing',phase_detail=:phase,"
            "metrics=(COALESCE(metrics::jsonb,'{}'::jsonb)||jsonb_build_object('nucc_handoff',CAST(:handoff AS jsonb)))::json,"
            "heartbeat_at=clock_timestamp() AT TIME ZONE 'UTC' WHERE run_id=:run_id AND node_id=:node_id "
            "AND engine='healthcare-mrf-api' AND importer='nucc' AND status='running' "
            "AND progress->>'attempt_id'=:attempt_id AND progress->>'attempt_started_at'=:attempt_started_at "
            "AND metrics->'nucc_handoff' IS NULL AND finished_at IS NULL RETURNING run_id"
        ),
        {**handoff, "phase": NUCC_HANDOFF_PHASE, "handoff": _canonical_json(handoff).decode("ascii")},
    )
    if changed != handoff["run_id"]:
        raise ReferenceFamilyArchiveError("NUCC native handoff attempt changed")


async def _require_nucc_native_location(
    session: Any,
    handoff: Mapping[str, Any],
    run: Mapping[str, Any],
) -> None:
    """Bind the logical worker run and exact original source parameters."""
    _require_transaction(session)
    if (
        run["node_id"] != handoff["node_id"]
        or _nucc_source_contract(handoff, run["params"]) != handoff["source_contract_sha256"]
    ):
        raise ReferenceFamilyArchiveError("NUCC native source or location differs")


async def require_nucc_native_handoff(session: Any, value: Any) -> dict[str, Any]:
    """Recheck persisted attempt, source contract, marker and exact physical stage."""
    locked_attempt_fn = archive_override("_nucc_locked_attempt", _nucc_locked_attempt)
    require_location_fn = archive_override("_require_nucc_native_location", _require_nucc_native_location)
    require_stage_fn = archive_override("_require_nucc_handoff_stage", _require_nucc_handoff_stage)
    handoff = archive_override("validate_nucc_native_handoff", validate_nucc_native_handoff)(value)
    run = await locked_attempt_fn(session, handoff, ("finalizing",))
    await require_location_fn(session, handoff, run)
    if (
        run["finished_at"] is not None
        or run["phase_detail"] != NUCC_HANDOFF_PHASE
        or (run["metrics"] or {}).get("nucc_handoff") != handoff
    ):
        raise ReferenceFamilyArchiveError("NUCC native handoff source or location differs")
    await require_stage_fn(session, handoff)
    return handoff


async def _require_nucc_handoff_stage(session: Any, handoff: Mapping[str, Any]) -> None:
    """Lock the named complete candidate and compare semantic index definitions."""
    native_stage_fn = archive_override("_nucc_native_stage", _nucc_native_stage)
    table = handoff["stage"]["table_name"]
    await session.execute(
        text(f"LOCK TABLE ONLY {_quoted(handoff['schema_name'])}.{_quoted(table)} IN ACCESS SHARE MODE NOWAIT")
    )
    observed = await native_stage_fn(session, handoff["schema_name"], table)
    expected = handoff["stage"]
    if observed["table_name"] != expected["table_name"] or sorted(
        index["definition"] for index in observed["indexes"]
    ) != sorted(index["definition"] for index in expected["indexes"]):
        raise ReferenceFamilyArchiveError("NUCC native stage layout differs")


def _nucc_abandonment(handoff: Mapping[str, Any], abandonment: Any) -> dict[str, Any]:
    """Decode only exact persisted abandoned custody, never caller-selected cleanup names."""
    if (
        type(abandonment) is not dict
        or set(abandonment)
        != {
            "contract",
            "preparation_id",
            "admission_sha256",
            "generation_id",
            "publication_fence",
            "reason",
            "stage_disposition",
            "physical_cleanup_completed",
            "same_run_readmission",
            "observed_run",
            "candidate_custody",
            "released_pins",
        }
        or abandonment["contract"] != NUCC_ABANDONMENT_CONTRACT
        or abandonment["reason"] not in {"terminal-cancellation", "completed-handoff-cancellation", "replaced-attempt"}
        or abandonment["stage_disposition"] != "retained-unpublished"
        or abandonment["physical_cleanup_completed"] is not False
        or abandonment["same_run_readmission"] != "requires-exact-candidate-cleanup-and-ledger-retirement"
        or abandonment["candidate_custody"]
        != {
            key: handoff[key]
            for key in (
                "schema_name",
                "attempt_id",
                "attempt_started_at",
                "handoff_sha256",
                "source_contract_sha256",
                "stage",
                "database_oid",
                "import_run_oid",
            )
            if key in handoff
        }
    ):
        raise ReferenceFamilyArchiveError("NUCC abandonment custody differs")
    for key in ("preparation_id", "generation_id", "publication_fence"):
        if str(UUID(abandonment[key])) != abandonment[key]:
            raise ReferenceFamilyArchiveError("NUCC abandonment identity differs")
    if (
        type(abandonment["admission_sha256"]) is not str
        or re.fullmatch(r"[0-9a-f]{64}", abandonment["admission_sha256"]) is None
    ):
        raise ReferenceFamilyArchiveError("NUCC abandonment digest differs")
    if len(_canonical_json(abandonment)) > 131072:
        raise ReferenceFamilyArchiveError("NUCC abandonment metadata exceeds its bound")
    return abandonment


async def _require_nucc_cleanup_run(
    session: Any,
    handoff: Mapping[str, Any],
    abandonment: Mapping[str, Any],
) -> None:
    """Lock the genuine actual run/history and its retained abandonment preimage."""
    require_location_fn = archive_override("_require_nucc_native_location", _require_nucc_native_location)
    locked = await session.execute(
        text(
            "SELECT * FROM mrf.import_run WHERE run_id=:run_id AND node_id=:node_id "
            "AND engine='healthcare-mrf-api' AND importer='nucc' AND octet_length(metrics::text)<=393216 "
            "AND octet_length(params::text)<=131072 FOR UPDATE NOWAIT"
        ),
        handoff,
    )
    run = locked.mappings().one_or_none()
    if run is None or type(run["params"]) is not dict or run["params"].get("test") or run["params"].get("test_mode"):
        raise ReferenceFamilyArchiveError("NUCC cleanup run differs")
    await require_location_fn(session, handoff, run)
    metrics = run["metrics"] or {}
    current = archive_override("validate_nucc_native_handoff", validate_nucc_native_handoff)(
        metrics.get("nucc_handoff")
    )
    observed_by_field: dict[str, Any] = {
        "run_id": handoff["run_id"],
        "node_id": handoff["node_id"],
        "status": run["status"],
        "progress": {key: (run["progress"] or {}).get(key) for key in ("attempt_id", "attempt_started_at")},
        "handoff_sha256": current["handoff_sha256"],
        "phase_detail": run["phase_detail"],
        "finished_at": str(run["finished_at"]) if run["finished_at"] else None,
    }
    if abandonment["reason"] in {"replaced-attempt", "completed-handoff-cancellation"}:
        observed_by_field.update(
            status="finalizing" if abandonment["reason"] == "replaced-attempt" else "canceling",
            phase_detail=NUCC_HANDOFF_PHASE if abandonment["reason"] == "replaced-attempt" else "cancel requested",
            finished_at=None,
        )
    if (
        metrics.get("nucc_native_publication") is not None
        or (metrics.get("nucc_native_abandonments") or {}).get(abandonment["preparation_id"]) != abandonment
        or (metrics.get("nucc_native_candidate_cleanups") or {}).get(abandonment["preparation_id"]) is not None
        or abandonment["observed_run"] != observed_by_field
        or any(current[key] != handoff[key] for key in ("run_id", "node_id", "schema_name"))
    ):
        raise ReferenceFamilyArchiveError("NUCC cleanup receipt differs")
    _require_nucc_cleanup_terminal(run, handoff, current, abandonment["reason"])


def _require_nucc_cleanup_terminal(
    run: Mapping[str, Any],
    handoff: Mapping[str, Any],
    current: Mapping[str, Any],
    reason: str,
) -> None:
    """Only a protected completed cancellation or genuine replaced attempt closes custody."""
    progress = run["progress"] or {}
    if (progress.get("attempt_id"), progress.get("attempt_started_at")) != (
        current["attempt_id"],
        current["attempt_started_at"],
    ):
        raise ReferenceFamilyArchiveError("NUCC cleanup attempt differs")
    is_canceled = run["status"] in {"canceled", "cancelled"} and run["finished_at"] is not None
    is_unfinished = run["finished_at"] is None and run["error"] is None
    is_fenced = (
        run["status"] == "canceling"
        and run["phase_detail"] == progress.get("message") == "cancel requested"
        and is_unfinished
    )
    if reason == "replaced-attempt":
        is_finalizing = run["status"] == "finalizing" and run["phase_detail"] == NUCC_HANDOFF_PHASE and is_unfinished
        if (
            current["attempt_id"] == handoff["attempt_id"]
            or current["attempt_started_at"] == handoff["attempt_started_at"]
            or not (is_finalizing or is_fenced or is_canceled)
            or _nucc_source_contract(current, run["params"]) != current["source_contract_sha256"]
        ):
            raise ReferenceFamilyArchiveError("NUCC replacement is not authenticated")
        return
    if current != handoff:
        raise ReferenceFamilyArchiveError("NUCC cleanup handoff differs")
    is_canceled = is_canceled and (reason == "terminal-cancellation" or progress.get("message") == "canceled")
    if reason not in {"terminal-cancellation", "completed-handoff-cancellation"} or not (
        is_canceled or reason == "completed-handoff-cancellation" and is_fenced
    ):
        raise ReferenceFamilyArchiveError("NUCC cancellation is not authenticated")


async def _require_nucc_cleanup_custody(
    session: Any,
    handoff: Mapping[str, Any],
    protected_owner_oid: Any = None,
) -> None:
    """Keep an isolated candidate out of every named serving projection before DROP."""
    read_authority_fn = archive_override(
        "read_reference_family_result_generation_authority", read_reference_family_result_generation_authority
    )
    native_stage_fn = archive_override("_nucc_native_stage", _nucc_native_stage)
    schema, table = handoff["schema_name"], handoff["stage"]["table_name"]
    await read_authority_fn(session, importer_id="nucc", schema_name=schema, lock=True)
    await session.execute(
        text(
            f"LOCK TABLE ONLY {_quoted(schema)}.nucc_taxonomy,{_quoted(schema)}.reference_family_result_generation IN ACCESS SHARE MODE NOWAIT"
        )
    )
    safe = await session.scalar(
        text(
            "SELECT NOT EXISTS(SELECT 1 FROM " + _quoted(schema) + ".reference_family_result_generation "
            "WHERE serving_schema=:schema AND :name=ANY(serving_relation_names)) "
            "AND :name<>'nucc_taxonomy' AND NOT EXISTS(SELECT 1 FROM pg_depend d JOIN pg_class c ON c.oid=d.objid "
            "WHERE d.refobjid=to_regclass(:relation) AND d.classid='pg_class'::regclass AND c.relkind='S')"
        ),
        {"schema": schema, "name": table, "relation": f"{_quoted(schema)}.{_quoted(table)}"},
    )
    if safe is not True:
        raise ReferenceFamilyArchiveError("NUCC candidate is serving or owns a sequence")
    await native_stage_fn(session, schema, table)


async def cleanup_nucc_native_handoff(
    session: Any,
    handoff: Any,
    *,
    abandonment: Any,
    runtime_owner_oids: Any = None,
    assert_unreferenced: Any,
) -> dict[str, Any]:
    """Restrictively remove only the unreferenced named abandoned candidate."""
    search_path_fn = archive_override("_nucc_catalog_search_path", _nucc_catalog_search_path)
    validate_handoff_fn = archive_override("validate_nucc_native_handoff", validate_nucc_native_handoff)
    abandonment_fn = archive_override("_nucc_abandonment", _nucc_abandonment)
    require_run_fn = archive_override("_require_nucc_cleanup_run", _require_nucc_cleanup_run)
    require_stage_fn = archive_override("_require_nucc_handoff_stage", _require_nucc_handoff_stage)
    require_custody_fn = archive_override("_require_nucc_cleanup_custody", _require_nucc_cleanup_custody)
    _require_transaction(session)
    handoff = validate_handoff_fn(handoff)
    abandonment = abandonment_fn(handoff, abandonment)
    if not callable(assert_unreferenced):
        raise ReferenceFamilyArchiveError("NUCC trusted cleanup authority is required")
    async with session.begin_nested():
        await session.connection()
        transaction = session.get_transaction()
        async with search_path_fn(session):
            await require_run_fn(session, handoff, abandonment)
            if await assert_unreferenced(session, handoff, abandonment) is not True:
                raise ReferenceFamilyArchiveError("NUCC candidate remains referenced")
            await require_stage_fn(session, handoff)
            await require_custody_fn(session, handoff)
            if (
                await assert_unreferenced(session, handoff, abandonment) is not True
                or not session.in_transaction()
                or session.get_transaction() is not transaction
            ):
                raise ReferenceFamilyArchiveError("NUCC cleanup transaction or references changed")
            await session.execute(
                text(f"DROP TABLE {_quoted(handoff['schema_name'])}.{_quoted(handoff['stage']['table_name'])} RESTRICT")
            )
        return dict(
            contract=NUCC_CLEANUP_CONTRACT,
            preparation_id=abandonment["preparation_id"],
            abandonment_sha256=nucc_native_digest(
                {
                    **{
                        key: abandonment[key]
                        for key in ("contract", "preparation_id", "generation_id", "publication_fence", "reason")
                    },
                    **{
                        key: handoff[key]
                        for key in ("run_id", "node_id", "attempt_id", "attempt_started_at", "row_count")
                    },
                    "relation": [handoff["schema_name"], handoff["stage"]["table_name"]],
                }
            ),
            handoff_sha256=handoff["handoff_sha256"],
            stage=handoff["stage"],
            stage_disposition="removed-unpublished",
            physical_cleanup_completed=True,
        )


async def _require_nucc_sealed_handoff(session: Any, handoff: Mapping[str, Any], legacy_owner: Any = None) -> None:
    """Recheck the persisted attempt and named candidate after native write closure."""
    locked_attempt_fn = archive_override("_nucc_locked_attempt", _nucc_locked_attempt)
    require_location_fn = archive_override("_require_nucc_native_location", _require_nucc_native_location)
    require_stage_fn = archive_override("_require_nucc_handoff_stage", _require_nucc_handoff_stage)
    run = await locked_attempt_fn(session, handoff, ("finalizing",))
    await require_location_fn(session, handoff, run)
    if (
        (run["metrics"] or {}).get("nucc_handoff") != handoff
        or run["finished_at"] is not None
        or run["phase_detail"] != NUCC_HANDOFF_PHASE
    ):
        raise ReferenceFamilyArchiveError("NUCC native sealed attempt differs")
    await require_stage_fn(session, handoff)


async def _freeze_and_validate_nucc_handoff(session: Any, handoff: Mapping[str, Any]) -> dict[str, Any]:
    schema, table = handoff["schema_name"], handoff["stage"]["table_name"]
    from process.provider_directory_generic_source_provision import freeze_fhir_source_snapshot

    owner, readers = archive_override("model_family_roles", model_family_roles)()
    driver = await archive_override("_native_model_copy_driver", _native_model_copy_driver)(
        session, ("execute", "fetch", "fetchval")
    )
    await freeze_fhir_source_snapshot(
        driver,
        schema,
        namespace_owner=owner,
        reader_roles=readers,
        application_roles=(),
        relation_names=(table,),
        freeze_schema=False,
    )
    validation = await archive_override("_validate_nucc_table_set", _validate_nucc_table_set)(session, schema, table)
    if validation["row_count"] != handoff["row_count"]:
        raise ReferenceFamilyArchiveError("NUCC native row accounting changed")
    return dict(handoff=handoff, validation=validation, validation_sha256=nucc_native_digest(validation))


async def complete_nucc_native_handoff(session: Any, handoff_by_field: Any, *, publication_continuation: Any) -> Any:
    """Close writes and validate before the once-only atomic named publication."""
    if not callable(publication_continuation):
        raise ReferenceFamilyArchiveError("NUCC trusted publication continuation is required")
    _require_transaction(session)
    async with session.begin_nested():
        await session.connection()
        handoff = await archive_override("require_nucc_native_handoff", require_nucc_native_handoff)(
            session, handoff_by_field
        )
        schema, table = handoff["schema_name"], handoff["stage"]["table_name"]
        transaction = session.get_transaction()
        prepared_dict = await _freeze_and_validate_nucc_handoff(session, handoff)
        cutover_by_field = {"has_run": False}

        async def cutover() -> dict[str, Any]:
            """Run the once-only named rename and generation CAS in the owning transaction."""
            if cutover_by_field["has_run"]:
                raise ReferenceFamilyArchiveError("NUCC native cutover already used")
            cutover_by_field["has_run"] = True
            if not session.in_transaction() or session.get_transaction() is not transaction:
                raise ReferenceFamilyArchiveError("NUCC native publisher transaction changed")
            await archive_override("_require_nucc_sealed_handoff", _require_nucc_sealed_handoff)(session, handoff)
            if await archive_attr("_relation_oid")(session, schema, "nucc_taxonomy") is not None:
                raise ReferenceFamilyArchiveError("NUCC retained predecessor was not relocated")
            await session.execute(text(f"ALTER TABLE {_quoted(schema)}.{_quoted(table)} RENAME TO nucc_taxonomy"))
            await archive_override("rename_nucc_published_indexes", rename_nucc_published_indexes)(
                session, schema_name=schema
            )
            published = await archive_override("_publish_nucc_handoff_generation", _publish_nucc_handoff_generation)(
                session, handoff
            )
            if published.relations != ((schema, "nucc_taxonomy"),):
                raise ReferenceFamilyArchiveError("NUCC native published relation differs")
            receipt_by_field = dict(
                contract=NUCC_IMMUTABLE_PUBLICATION_CONTRACT
                if handoff["contract"] == NUCC_IMMUTABLE_HANDOFF_CONTRACT
                else NUCC_PUBLICATION_CONTRACT,
                **prepared_dict,
                result_generation=published.as_dict(),
            )
            archive_override("validate_nucc_native_publication", validate_nucc_native_publication)(receipt_by_field)
            await archive_override("_finish_nucc_native_attempt", _finish_nucc_native_attempt)(
                session, receipt_by_field
            )
            return receipt_by_field

        publication_result = await publication_continuation(session, prepared_dict, cutover)
        if not cutover_by_field["has_run"]:
            raise ReferenceFamilyArchiveError("NUCC native cutover was not completed")
        return publication_result


def validate_nucc_native_publication(receipt_by_field: Any) -> dict[str, Any]:
    """Preserve historical bytes while validating semantic data and generation progress."""
    fields = {"contract", "handoff", "validation", "validation_sha256", "result_generation"}
    if (
        type(receipt_by_field) is not dict
        or set(receipt_by_field) not in (fields, fields | {"sealed_owner_oid"})
        or receipt_by_field["contract"] not in {NUCC_PUBLICATION_CONTRACT, NUCC_IMMUTABLE_PUBLICATION_CONTRACT}
    ):
        raise ReferenceFamilyArchiveError("NUCC native publication differs")
    receipt = json.loads(_canonical_json(receipt_by_field))
    handoff = archive_override("validate_nucc_native_handoff", validate_nucc_native_handoff)(receipt["handoff"])
    if ("sealed_owner_oid" in receipt) != ("database_oid" in handoff):
        raise ReferenceFamilyArchiveError("NUCC native publication edition differs")
    is_immutable = receipt["contract"] == NUCC_IMMUTABLE_PUBLICATION_CONTRACT
    if is_immutable != (handoff["contract"] == NUCC_IMMUTABLE_HANDOFF_CONTRACT):
        raise ReferenceFamilyArchiveError("NUCC native publication contract differs")
    validation = receipt["validation"]
    if (
        type(validation) is not dict
        or set(validation) != {"contract", "row_count", "csv_upper_bound"}
        or validation["contract"] != "nucc-indexed-set.v1"
        or type(validation["row_count"]) is not int
        or validation["row_count"] != handoff["row_count"]
        or type(validation["csv_upper_bound"]) is not int
        or not 0 < validation["csv_upper_bound"] <= 8 * 1024**2
        or nucc_native_digest(validation) != receipt["validation_sha256"]
    ):
        raise ReferenceFamilyArchiveError("NUCC native publication validation differs")
    authority = _nucc_result_authority(receipt["result_generation"], declared_schema=handoff["schema_name"])
    incumbent = _nucc_result_authority(
        handoff["incumbent"], allow_untracked=is_immutable, declared_schema=handoff["schema_name"]
    )
    if (
        authority.serving_generation is None
        or authority.local_lineage_id != incumbent.local_lineage_id
        or authority.local_generation != incumbent.local_generation + 1
        or authority.serving_generation.origin_lineage_id != authority.local_lineage_id
        or authority.serving_generation.origin_generation != authority.local_generation
        or authority.relations != ((handoff["schema_name"], "nucc_taxonomy"),)
    ):
        raise ReferenceFamilyArchiveError("NUCC native publication generation differs")
    return receipt


async def _finish_nucc_native_attempt(session: Any, receipt: Mapping[str, Any]) -> None:
    """Keep handoff/attempt/unrelated metrics while CAS-completing this real run."""
    handoff = receipt["handoff"]
    changed = await session.scalar(
        text(
            f"UPDATE {_quoted(handoff['schema_name'])}.import_run SET status='succeeded',phase_detail='nucc published',"
            "finished_at=clock_timestamp() AT TIME ZONE 'UTC',heartbeat_at=clock_timestamp() AT TIME ZONE 'UTC',error=NULL,"
            "metrics=(metrics::jsonb||jsonb_build_object('nucc_native_publication',CAST(:receipt AS jsonb)))::json,"
            "progress=(progress::jsonb||jsonb_build_object('phase','nucc published','pct',100,'unit','rows',"
            "'done',CAST(:rows AS bigint),'total',CAST(:rows AS bigint),'message','succeeded'))::json "
            "WHERE run_id=:run_id AND node_id=:node_id AND importer='nucc' AND status='finalizing' "
            "AND phase_detail=:phase AND finished_at IS NULL AND error IS NULL "
            "AND progress->>'attempt_id'=:attempt_id AND progress->>'attempt_started_at'=:attempt_started_at "
            "AND metrics::jsonb->'nucc_handoff'=CAST(:handoff AS jsonb) RETURNING run_id"
        ),
        {
            **handoff,
            "phase": NUCC_HANDOFF_PHASE,
            "rows": handoff["row_count"],
            "handoff": _canonical_json(handoff).decode("ascii"),
            "receipt": _canonical_json(receipt).decode("ascii"),
        },
    )
    if changed != handoff["run_id"]:
        raise ReferenceFamilyArchiveError("NUCC native success fence changed")


async def read_nucc_native_publication(session: Any, value: Any) -> dict[str, Any] | None:
    """Read exact historical committed success without assuming it is still current."""
    locked_attempt_fn = archive_override("_nucc_locked_attempt", _nucc_locked_attempt)
    require_location_fn = archive_override("_require_nucc_native_location", _require_nucc_native_location)
    handoff = archive_override("validate_nucc_native_handoff", validate_nucc_native_handoff)(value)
    run = await locked_attempt_fn(session, handoff, ("finalizing", "succeeded", "canceling", "canceled", "cancelled"))
    await require_location_fn(session, handoff, run)
    receipt = (run["metrics"] or {}).get("nucc_native_publication")
    if receipt is None:
        return None
    receipt = archive_override("validate_nucc_native_publication", validate_nucc_native_publication)(receipt)
    if receipt["handoff"] != handoff or run["status"] != "succeeded" or run["finished_at"] is None:
        raise ReferenceFamilyArchiveError("NUCC native committed receipt differs")
    return receipt


async def read_nucc_native_handoff(session: Any, value: Any) -> dict[str, Any] | None:
    """Resolve a possible worker COMMIT using authentic persisted attempt evidence."""
    locked_attempt_fn = archive_override("_nucc_locked_attempt", _nucc_locked_attempt)
    require_location_fn = archive_override("_require_nucc_native_location", _require_nucc_native_location)
    validate_handoff_fn = archive_override("validate_nucc_native_handoff", validate_nucc_native_handoff)
    handoff = validate_handoff_fn(value)
    run = await locked_attempt_fn(
        session, handoff, ("running", "finalizing", "succeeded", "canceling", "canceled", "cancelled")
    )
    await require_location_fn(session, handoff, run)
    persisted = (run["metrics"] or {}).get("nucc_handoff")
    if persisted is None:
        return None
    if validate_handoff_fn(persisted) != handoff or run["status"] == "running":
        raise ReferenceFamilyArchiveError("NUCC native committed handoff differs")
    return handoff


async def reconcile_nucc_native_handoff(database: Any, handoff: Any) -> dict[str, Any] | None:
    """Finish a shielded readback before classifying transport failure or cancellation."""
    read_handoff_fn = archive_override("read_nucc_native_handoff", read_nucc_native_handoff)

    async def read() -> dict[str, Any] | None:
        """Read the exact possible commit in its own real transaction."""
        async with database.transaction() as session:
            return await read_handoff_fn(session, handoff)

    pending = asyncio.create_task(read())
    while True:
        try:
            return await asyncio.shield(pending)
        except asyncio.CancelledError:
            if pending.cancelled():
                raise


async def cleanup_nucc_retained_publication(
    session: Any,
    *,
    inventory: Any,
    assert_unreferenced: Any,
) -> dict[str, Any]:
    """Drop a named predecessor; the trusted callback holds its reference-claim locks through COMMIT."""
    retained_inventory_fn = archive_attr("_nucc_retained_inventory")
    require_retained_fn = archive_attr("_require_nucc_retained_physical")
    search_path_fn = archive_override("_nucc_catalog_search_path", _nucc_catalog_search_path)
    read_authority_fn = archive_override(
        "read_reference_family_result_generation_authority", read_reference_family_result_generation_authority
    )
    _require_transaction(session)
    inventory = retained_inventory_fn(inventory)
    if not callable(assert_unreferenced):
        raise ReferenceFamilyArchiveError("NUCC trusted retirement authority is required")
    async with session.begin_nested():
        await session.connection()
        transaction = session.get_transaction()
        relation = inventory["relations"][0]
        qualified = f"{_quoted(relation['schema_name'])}.{_quoted(relation['relation_name'])}"
        async with search_path_fn(session):
            await read_authority_fn(session, importer_id="nucc", schema_name="mrf", lock=True)
            if await assert_unreferenced(session, inventory) is not True:
                raise ReferenceFamilyArchiveError("NUCC retained publication remains referenced")
            await session.execute(text(f"LOCK TABLE ONLY {qualified} IN ACCESS SHARE MODE NOWAIT"))
            await session.execute(
                text(
                    "LOCK TABLE ONLY mrf.nucc_taxonomy,mrf.reference_family_result_generation IN ACCESS SHARE MODE NOWAIT"
                )
            )
            await require_retained_fn(session, inventory)
            if (
                await assert_unreferenced(session, inventory) is not True
                or not session.in_transaction()
                or session.get_transaction() is not transaction
            ):
                raise ReferenceFamilyArchiveError("NUCC retirement transaction or references changed")
            await session.execute(text(f"DROP TABLE {qualified} RESTRICT"))
            await session.execute(text(f"DROP SCHEMA {_quoted(relation['schema_name'])} RESTRICT"))
        named_inventory_by_field = {
            "relations": [{"schema_name": relation["schema_name"], "relation_name": relation["relation_name"]}]
        }
        return {
            "inventory_sha256": nucc_native_digest(named_inventory_by_field),
            "removed_schema": relation["schema_name"],
        }
