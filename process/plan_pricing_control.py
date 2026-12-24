# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exact request replay and producer delivery state for pricing control runs."""

import hashlib
import json

from sqlalchemy import and_, case, cast, func, literal, or_
from sqlalchemy.dialects.postgresql import JSONB

PRICING_IMPORTERS = frozenset({"plan-pricing-projection", "plan-pricing-prewarm", "plan-pricing-em-distance"})
DELIVERY_FIELD = "plan_pricing_enqueue_delivery"
CANCEL_FIELD = "plan_pricing_cancel_run_id"
PUBLISH_FIELD = "plan_pricing_committing_projection_id"
PRICING_GENERATION_LOCK_PREFIX = "plan-pricing-factor-generation:"


def pricing_generation_lock_key(projection_id: str) -> str:
    """Return the shared transaction advisory lock key coordinating one factor generation."""
    return PRICING_GENERATION_LOCK_PREFIX + projection_id


def where_pricing_worker_can_write(statement, model, status):
    """Keep normal task interruption from reversing a durable operator decision."""
    can_write = model.metrics[CANCEL_FIELD].as_string().is_distinct_from(model.run_id)
    if status != "succeeded":
        can_write = and_(can_write, model.metrics[PUBLISH_FIELD].as_string().is_(None))
    return statement.where(or_(model.importer != "plan-pricing-projection", can_write))


def pricing_control_digest(payload, *, domain=None):
    """Keep the existing protected journal's canonical JSON and key domains."""
    body = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    return hashlib.sha256((body if domain is None else domain + ":" + body).encode()).hexdigest()


def require_pricing_replay(existing, expected):
    """A durable key owns the complete persisted request, including its parent."""
    if expected["importer"] not in PRICING_IMPORTERS:
        return
    fields = ("engine", "node_id", "importer", "idempotency_key", "retry_of_run_id", "params")
    encoded_requests = [
        json.dumps(
            {name: record.get(name) for name in fields},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
        for record in (existing, expected)
    ]
    if encoded_requests[0] != encoded_requests[1]:
        raise ValueError("pricing idempotency key belongs to a different request")


def initial_delivery(run_id):
    """Persist intent before the producer can send anything to Redis."""
    return {"run_id": run_id, "state": "pending"}


PRODUCER_FIELDS = ("enqueue_adapter", "queue", "function", "job_id")


def _producer_state(current):
    fields = (DELIVERY_FIELD, *PRODUCER_FIELDS)
    producer = func.jsonb_build_object(*(value for name in fields for value in (name, current[name])))
    cancel = func.jsonb_strip_nulls(func.jsonb_build_object(CANCEL_FIELD, current[CANCEL_FIELD]))
    return producer.op("||")(cancel)


def preserve_delivery(model, metrics):
    """Worker, cancellation and reconciliation writes cannot erase producer state."""
    current = func.coalesce(cast(model.metrics, JSONB), literal({}, type_=JSONB))
    supplied = cast(literal(metrics, type_=JSONB), JSONB)
    enqueue_identity = func.jsonb_strip_nulls(
        func.jsonb_build_object(*(value for name in PRODUCER_FIELDS for value in (name, current[name])))
    )
    return case(
        (
            and_(model.importer.in_(sorted(PRICING_IMPORTERS)), current.has_key(DELIVERY_FIELD)),
            supplied.op("||")(_producer_state(current)),
        ),
        # Worker repair checks its job hint against the stored run, so a worker write must not erase it.
        (current.has_key("job_id"), enqueue_identity.op("||")(supplied)),
        else_=supplied,
    )


def enqueue_ack_values(model, run):
    """Settle only this producer while preserving newer lifecycle state."""
    initial = and_(
        model.status == "queued",
        model.phase_detail == "created",
        model.finished_at.is_(None),
        model.progress["attempt_id"].as_string().is_(None),
        model.progress["attempt_started_at"].as_string().is_(None),
    )
    values_by_field = {
        field: case((initial, literal(run[field], type_=model.__table__.c[field].type)), else_=model.__table__.c[field])
        for field in ("status", "phase_detail", "heartbeat_at", "progress", "error")
    }
    current = func.coalesce(cast(model.metrics, JSONB), literal({}, type_=JSONB))
    acknowledged = cast(literal(run["metrics"], type_=JSONB), JSONB)
    # An enqueue exception can lose the reply after Redis accepted the job.
    state = "unknown" if (run.get("error") or {}).get("code") == "enqueue_failed" else "settled"
    marker_by_field = {"run_id": run["run_id"], "state": state, "outcome": run["status"]}
    values_by_field["metrics"] = (
        case((initial, current.op("||")(acknowledged)), else_=current)
        .op("||")(_producer_state(current))
        .op("||")(func.jsonb_build_object(DELIVERY_FIELD, cast(literal(marker_by_field, type_=JSONB), JSONB)))
    )
    return values_by_field
