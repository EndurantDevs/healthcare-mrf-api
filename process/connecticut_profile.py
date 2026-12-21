# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Connecticut physician and resident profile importer."""

from __future__ import annotations

from typing import Any

import click

from process.connecticut_profile_rows import (
    AGENCY,
    CONNECTICUT_SOCRATA_CONFIG,
    COVERAGE_SCOPE,
    ROSTER_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    bind_connecticut_provider,
    build_connecticut_binding_context,
    parse_connecticut_roster,
)
from process.connecticut_profile_store import CATEGORIES, IMPORTER, completion, store
from process.socrata_profile_runner import SocrataRunnerConfig, run_socrata_profile_import

RUNNER_CONFIG = SocrataRunnerConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    jurisdiction="CT",
    schema_version=SCHEMA_VERSION,
    agency=AGENCY,
    roster_url=ROSTER_URL,
    coverage_scope=COVERAGE_SCOPE,
    categories=CATEGORIES,
    error_prefix="connecticut_profile",
    label="Connecticut",
    artifact_root_env="HLTHPRT_CT_DCP_ARTIFACT_ROOT",
    default_artifact_root="/work/connecticut-dcp",
    socrata_config=CONNECTICUT_SOCRATA_CONFIG,
    store=store,
    completion=completion,
    parse_roster_fn=parse_connecticut_roster,
    build_binding_context_fn=build_connecticut_binding_context,
    bind_provider_fn=bind_connecticut_provider,
)


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire active Connecticut physician and resident profiles, bind to NPPES, and publish atomically."""
    return await run_socrata_profile_import(ctx, task, RUNNER_CONFIG)


@click.command(help="Submit the Connecticut physician profile cohort through the managed import API.")
def connecticut_dcp_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Connecticut profile imports require the managed import API.")
