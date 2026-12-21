# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Colorado DORA physician profile importer."""

from __future__ import annotations

from typing import Any

import click

from process.colorado_profile_rows import (
    AGENCY,
    COLORADO_SOCRATA_CONFIG,
    COVERAGE_SCOPE,
    ROSTER_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    bind_colorado_provider,
    build_colorado_binding_context,
    parse_colorado_roster,
)
from process.colorado_profile_store import CATEGORIES, IMPORTER, completion, store
from process.socrata_profile_runner import SocrataRunnerConfig, run_socrata_profile_import

RUNNER_CONFIG = SocrataRunnerConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    jurisdiction="CO",
    schema_version=SCHEMA_VERSION,
    agency=AGENCY,
    roster_url=ROSTER_URL,
    coverage_scope=COVERAGE_SCOPE,
    categories=CATEGORIES,
    error_prefix="colorado_profile",
    label="Colorado",
    artifact_root_env="HLTHPRT_CO_DORA_ARTIFACT_ROOT",
    default_artifact_root="/work/colorado-dora",
    socrata_config=COLORADO_SOCRATA_CONFIG,
    store=store,
    completion=completion,
    parse_roster_fn=parse_colorado_roster,
    build_binding_context_fn=build_colorado_binding_context,
    bind_provider_fn=bind_colorado_provider,
)


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire active Colorado DORA physician profiles, bind to NPPES, and publish atomically."""
    return await run_socrata_profile_import(ctx, task, RUNNER_CONFIG)


@click.command(help="Submit the Colorado DORA physician profile cohort through the managed import API.")
def colorado_dora_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Colorado profile imports require the managed import API.")
