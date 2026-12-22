# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Delaware Division of Professional Regulation physician profile importer."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import click

from process.delaware_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    DELAWARE_SOCRATA_CONFIG,
    ROSTER_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    bind_delaware_provider,
    build_delaware_binding_context,
    parse_delaware_roster,
)
from process.delaware_profile_store import CATEGORIES, IMPORTER, completion, store
from process.socrata_profile_runner import (
    SocrataRunnerConfig,
    resolve_socrata_artifact_root,
    run_socrata_profile_import,
)

RUNNER_CONFIG = SocrataRunnerConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    jurisdiction="DE",
    schema_version=SCHEMA_VERSION,
    agency=AGENCY,
    roster_url=ROSTER_URL,
    coverage_scope=COVERAGE_SCOPE,
    categories=CATEGORIES,
    error_prefix="delaware_profile",
    label="Delaware",
    artifact_root_env="HLTHPRT_DE_DPR_ARTIFACT_ROOT",
    default_artifact_root="/work/delaware-dpr",
    socrata_config=DELAWARE_SOCRATA_CONFIG,
    store=store,
    completion=completion,
    parse_roster_fn=parse_delaware_roster,
    build_binding_context_fn=build_delaware_binding_context,
    bind_provider_fn=bind_delaware_provider,
)


def _artifact_root() -> Path:
    return resolve_socrata_artifact_root(
        RUNNER_CONFIG.artifact_root_env,
        RUNNER_CONFIG.default_artifact_root,
        RUNNER_CONFIG.error_prefix,
    )


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire active Delaware DPR physician profiles, bind to NPPES, and publish atomically."""
    return await run_socrata_profile_import(ctx, task, RUNNER_CONFIG)


@click.command(help="Submit the Delaware DPR physician profile cohort through the managed import API.")
def delaware_dpr_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Delaware profile imports require the managed import API.")
