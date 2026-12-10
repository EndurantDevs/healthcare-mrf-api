# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bound release-triggered pricing work on the ordinary authenticated control lane."""

import json
import os
import re

from process.plan_pricing_control import pricing_control_digest, require_pricing_replay

WORK_LIMITS_SETTING = "HLTHPRT_PLAN_PRICING_WORK_LIMITS"
_LIMIT_FIELDS = (
    "code_membership_probes",
    "projection_membership_probes",
    "code_member_cells",
    "projection_member_cells",
)
_ROOT_PREFIX = "plan-pricing-projection:"
_RETRY_PREFIX = "plan-pricing-projection-retry:"
_HEX = re.compile(r"[0-9a-f]{64}")
_TERMINAL_FAILURE = {"failed", "canceled", "cancelled", "dead_letter"}


def require(condition, code):
    """Refuse an incomplete protected control invariant."""
    if not condition:
        raise ValueError("pricing_control_" + code)


def configured_work_limits():
    """Load operator-calibrated per-code and total row limits together."""
    raw = os.getenv(WORK_LIMITS_SETTING)
    if not raw:
        return None
    try:
        values = json.loads(raw)
    except ValueError as exc:
        raise ValueError("pricing projection work limits are invalid") from exc
    if not isinstance(values, dict) or set(values) != set(_LIMIT_FIELDS):
        raise ValueError("pricing projection work limits are invalid")
    limits = tuple(values[name] for name in _LIMIT_FIELDS)
    # Leave room for the extra probe row used to detect an exceeded SQL LIMIT.
    if any(type(value) is not int or not 0 < value < 2**63 - 1 for value in limits):
        raise ValueError("pricing projection work limits are invalid")
    if limits[0] > limits[1] or limits[2] > limits[3]:
        raise ValueError("pricing projection per-code limit exceeds projection limit")
    return limits


def is_reserved_pricing_run(run):
    """Recognize releases and their retry lineage before parsing the request key."""
    key = run.get("idempotency_key")
    return run.get("importer") == "plan-pricing-projection" and (
        (isinstance(key, str) and key.startswith((_ROOT_PREFIX, _RETRY_PREFIX))) or bool(run.get("retry_of_run_id"))
    )


def require_pricing_admission(run):
    """Admit reserved keys only for calibrated release-triggered projections."""
    if not is_reserved_pricing_run(run):
        return
    if configured_work_limits() is None:
        raise ValueError("pricing control schema is unavailable or invalid")
    prefix = _RETRY_PREFIX if run.get("retry_of_run_id") else _ROOT_PREFIX
    key = run.get("idempotency_key") or ""
    require(
        run.get("triggered_by") == "release"
        and isinstance(key, str)
        and key.startswith(prefix)
        and _HEX.fullmatch(key[len(prefix) :]),
        "release_key_invalid",
    )


def require_release_pricing_replay(existing, expected):
    """Allow an active release run to satisfy only its exact request."""
    if is_reserved_pricing_run(expected):
        require_pricing_replay(existing, expected)


async def require_pricing_retry_lineage(request, get_run):
    """Derive each retry key from the terminal parent and the original release."""
    if not is_reserved_pricing_run(request) or not request.get("retry_of_run_id"):
        return
    ancestors = [request]
    while parent_id := ancestors[-1].get("retry_of_run_id"):
        # The release client admits at most two retries of a single projection.
        require(len(ancestors) <= 2, "retry_lineage_invalid")
        parent = await get_run(parent_id)
        require(parent and parent.get("status") in _TERMINAL_FAILURE, "retry_parent_not_terminal")
        require_pricing_admission(parent)
        require(is_reserved_pricing_run(parent), "retry_parent_invalid")
        require_pricing_replay(
            parent,
            {
                **request,
                "idempotency_key": parent.get("idempotency_key"),
                "retry_of_run_id": parent.get("retry_of_run_id"),
            },
        )
        ancestors.append(parent)
    for child in ancestors[:-1]:
        expected_key = _RETRY_PREFIX + pricing_control_digest(
            {"admission_key": ancestors[-1]["idempotency_key"], "retry_of_run_id": child["retry_of_run_id"]},
            domain="plan_pricing_projection_retry_v1",
        )
        require(child.get("idempotency_key") == expected_key, "retry_key_invalid")
