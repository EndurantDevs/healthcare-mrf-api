# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Washington State Department of Health physician profile importer."""

from __future__ import annotations

from typing import Any

import click

from process.socrata_profile_runner import SocrataRunnerConfig, run_socrata_profile_import
from process.washington_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    ROSTER_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    WASHINGTON_SOCRATA_CONFIG,
    bind_washington_provider,
    build_washington_binding_context,
    parse_washington_roster,
)
from process.washington_profile_store import CATEGORIES, IMPORTER, completion, store

RUNNER_CONFIG = SocrataRunnerConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    jurisdiction="WA",
    schema_version=SCHEMA_VERSION,
    agency=AGENCY,
    roster_url=ROSTER_URL,
    coverage_scope=COVERAGE_SCOPE,
    categories=CATEGORIES,
    error_prefix="washington_profile",
    label="Washington",
    artifact_root_env="HLTHPRT_WA_DOH_ARTIFACT_ROOT",
    default_artifact_root="/work/washington-doh",
    socrata_config=WASHINGTON_SOCRATA_CONFIG,
    store=store,
    completion=completion,
    parse_roster_fn=parse_washington_roster,
    build_binding_context_fn=build_washington_binding_context,
    bind_provider_fn=bind_washington_provider,
)


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire active Washington DOH physician profiles, bind to NPPES, and publish atomically."""
    return await run_socrata_profile_import(ctx, task, RUNNER_CONFIG)


@click.command(help="Submit the Washington DOH physician profile cohort through the managed import API.")
def washington_doh_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Washington profile imports require the managed import API.")
