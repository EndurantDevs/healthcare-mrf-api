# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Command-line argument forwarding and retained-artifact lease guard for PTG imports."""

from __future__ import annotations

import uuid
from typing import Any

from process.ptg_parts.cigna_toc_dispatch import validate_collection_main_inputs
from process.ptg_parts.config import (
    PTG2_PROVIDER_GRAPH_V4_ENV,
    is_provider_graph_v4_enabled,
    scoped_ptg_lane_overrides,
)
from process.ptg_parts.input_artifact_retention import artifact_lease_context, guard_artifact_lease
from process.ptg_pipeline.compat import ptg_attr, ptg_override


def _forwarded_main_arguments(
    explicit_arguments_by_name: dict[str, Any],
) -> dict[str, Any]:
    runtime_options_by_name = dict(explicit_arguments_by_name.pop("runtime_options_by_name", {}))
    allowed_runtime_options = {
        "control_run_id",
        "control_attempt_id",
        "control_attempt_started_at",
        "full_rebuild_scope_digest",
        "cigna_toc_collection_proof",
        "provider_graph_v4",
    }
    unsupported_options = sorted(set(runtime_options_by_name) - allowed_runtime_options)
    if unsupported_options:
        unsupported = ", ".join(unsupported_options)
        raise TypeError(f"main() got unexpected keyword argument(s): {unsupported}")
    return {
        **explicit_arguments_by_name,
        **runtime_options_by_name,
    }


async def _guard_ptg_main_artifact_lease(
    forwarded_arguments: dict[str, Any],
) -> dict[str, Any]:
    """Run the forwarded import arguments under one retained-artifact lease."""

    if forwarded_arguments.get("full_rebuild_scope_digest") is None:
        forwarded_arguments.pop("full_rebuild_scope_digest", None)
    if forwarded_arguments.get("cigna_toc_collection_proof") is None:
        forwarded_arguments.pop("cigna_toc_collection_proof", None)
    is_provider_graph_v4 = ptg_override("is_provider_graph_v4_enabled", is_provider_graph_v4_enabled)(
        forwarded_arguments.pop("provider_graph_v4", None)
    )
    ptg_override("validate_collection_main_inputs", validate_collection_main_inputs)(forwarded_arguments)
    lease_owner = str(
        forwarded_arguments.get("control_run_id")
        or forwarded_arguments.get("import_id")
        or forwarded_arguments.get("source_key")
        or f"standalone-{uuid.uuid4().hex}"
    )
    lease_ctx = ptg_override("artifact_lease_context", artifact_lease_context)
    guard_lease = ptg_override("guard_artifact_lease", guard_artifact_lease)
    lane_overrides = ptg_override("scoped_ptg_lane_overrides", scoped_ptg_lane_overrides)
    main_with_lease = ptg_attr("_main_with_artifact_lease")
    with lane_overrides({PTG2_PROVIDER_GRAPH_V4_ENV: "true" if is_provider_graph_v4 else "false"}):
        with lease_ctx(owner=f"ptg:{lease_owner}") as lease:
            return await guard_lease(lease, main_with_lease(**forwarded_arguments))
