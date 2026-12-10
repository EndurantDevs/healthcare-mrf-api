# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare a writer's private input and select its persisted publication attempt."""

from datetime import UTC, datetime
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from sqlalchemy import text

from process import reference_family_archive as native
from process import scoped_catalog_named_generation as generations
from process import scoped_catalog_named_storage as storage
from process.scoped_catalog_retention import canonical_metadata

IMPORTERS = frozenset(("claims-pricing", "claims-procedures", "drug-claims", "clinical-reference"))
CONTRACT = "shared-catalog-writer.v1"
METRIC = "scoped_catalog_handoff"
_KEYS = {
    "contract",
    "importer_id",
    "schema_name",
    "run_id",
    "attempt_id",
    "attempt_started_at",
    "node_id",
    "input_schema",
    "code_generation",
    "previous_companion_generation",
    "params",
    "metrics",
}


def dataset_id(importer, run_id):
    """A given run may prepare only its own namespace."""
    if importer not in IMPORTERS or type(run_id) is not str or not 1 <= len(run_id) <= 128:
        raise ValueError("catalog input requires a writer run")
    return uuid5(NAMESPACE_URL, f"catalog-writer/{importer}/{run_id}")


def input_schema(importer, run_id):
    """Name the source inputs independently of their final serving schema."""
    return "catalog_input_" + dataset_id(importer, run_id).hex


def family(importer):
    """Both claims entry points replace the same companion tables."""
    return "claims-pricing" if importer == "claims-procedures" else importer


async def companion_generation(session, schema, importer, *, lock=False):
    """Read the publication slot also used by archive transfers."""
    query = (
        f"SELECT generation::text FROM {storage.qualified(schema, 'catalog_writer_generation')} WHERE importer=:family"
    )
    if lock:
        query += " FOR UPDATE NOWAIT"
    return (await session.execute(text(query), {"family": family(importer)})).scalar_one()


def require_complete_input(test_mode):
    """Sampled inputs cannot replace complete serving tables."""
    if test_mode:
        raise ValueError("catalog publication requires a complete import")


def require_attempt(value, attempt):
    """Match the managed callback to the persisted run before returning its result."""
    if attempt is not None and any(
        value.get(key) != attempt[key] for key in ("run_id", "attempt_id", "attempt_started_at")
    ):
        raise RuntimeError("catalog writer acquisition attempt changed")


def validate_handoff(value):
    """Validate the source coordinates and the closed handoff fields."""
    if type(value) is not dict or set(value) != _KEYS or value["contract"] != CONTRACT:
        raise ValueError("catalog writer handoff is invalid")
    if any(
        type(value[k]) is not str or not 1 <= len(value[k]) <= 128
        for k in ("run_id", "attempt_id", "attempt_started_at", "node_id")
    ):
        raise ValueError("catalog writer attempt is invalid")
    if (
        native._schema_name(value["schema_name"]) != value["schema_name"]
        or value["input_schema"] != input_schema(value["importer_id"], value["run_id"])
        or not isinstance(value["params"], dict)
        or not isinstance(value["metrics"], dict)
    ):
        raise ValueError("catalog writer input differs")
    require_complete_input(value["params"].get("test_mode", False))
    previous = value["previous_companion_generation"]
    if previous is not None and (not isinstance(previous, str) or str(UUID(previous)) != previous):
        raise ValueError("invalid companion generation")
    job_generation(value)
    return value


def job_generation(handoff):
    """Return the dictionary revision used to launch the managed attempt."""
    return generations.logical_generation(handoff["code_generation"])


def validate_run(run, handoff):
    """Require the run and its persisted acquisition parameters to agree."""
    validate_handoff(handoff)
    progress = run["progress"] or {}
    if (
        run["run_id"] != handoff["run_id"]
        or run["importer"] != handoff["importer_id"]
        or run["node_id"] != handoff["node_id"]
        or run["params"] != handoff["params"]
        or any(progress.get(k) != handoff[k] for k in ("attempt_id", "attempt_started_at"))
        or (run["metrics"] or {}).get(METRIC) != handoff
    ):
        raise ValueError("catalog writer attempt changed")


async def current_run(session, schema, run_id, *, lock=False):
    """Read the managed source record using its logical run ID."""
    statement = f"SELECT * FROM {storage.qualified(schema, 'import_run')} WHERE run_id=:run_id"
    if lock:
        statement += " FOR UPDATE"
    run = (await session.execute(text(statement), {"run_id": run_id})).mappings().one_or_none()
    if run is None or run["engine"] != "healthcare-mrf-api" or run["importer"] not in IMPORTERS:
        raise ValueError("catalog writer run is unavailable")
    return run


async def store_prepared(session, schema, run, metrics, *, context=None):
    """Attach the candidate to its run atomically with the private stage transfer."""
    from process.scoped_catalog_named_publication import PHASE

    # Split claims finalizers have a durable run ID and their own finalize lease.
    # Their first protected continuation establishes the attempt coordinates under the run row lock.
    progress = run["progress"] or {}
    selectors = (progress.get("attempt_id"), progress.get("attempt_started_at"))
    if selectors == (None, None) and run["importer"] != "clinical-reference":
        selectors = (str(uuid4()), datetime.now(UTC).isoformat(timespec="microseconds"))
    require_attempt({"run_id": run["run_id"], "attempt_id": selectors[0], "attempt_started_at": selectors[1]}, context)
    if run["status"] not in {"running", "finalizing"} or run["error"] is not None or run["finished_at"] is not None:
        raise RuntimeError("catalog writer cannot prepare this run")
    if (run["metrics"] or {}).get(METRIC) is not None:
        raise RuntimeError("catalog writer already has a publication attempt")
    vector = await generations.read_generations(session, schema)
    handoff = validate_handoff(
        {
            "contract": CONTRACT,
            "schema_name": schema,
            "importer_id": run["importer"],
            "run_id": run["run_id"],
            "attempt_id": selectors[0],
            "attempt_started_at": selectors[1],
            "node_id": run["node_id"],
            "input_schema": input_schema(run["importer"], run["run_id"]),
            "code_generation": vector["code-sets"],
            "previous_companion_generation": await companion_generation(session, schema, run["importer"]),
            "params": run["params"],
            "metrics": metrics,
        }
    )
    await session.execute(
        text(
            f"UPDATE {storage.qualified(schema, 'import_run')} SET status='finalizing',phase_detail=:phase,"
            "heartbeat_at=timezone('UTC',clock_timestamp()),progress=(coalesce(progress::jsonb,'{}'::jsonb)"
            "||CAST(:selectors AS jsonb))::json,metrics=(coalesce(metrics::jsonb,'{}'::jsonb)"
            "||jsonb_build_object('scoped_catalog_handoff',CAST(:handoff AS jsonb)))::json WHERE run_id=:run_id"
        ),
        {
            "phase": PHASE,
            "selectors": canonical_metadata(dict(zip(("attempt_id", "attempt_started_at"), selectors))),
            "handoff": canonical_metadata(handoff),
            "run_id": run["run_id"],
        },
    )
    return handoff
