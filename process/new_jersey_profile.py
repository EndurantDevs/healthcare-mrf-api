# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed New Jersey Health Care Profile (NJHCP) physician profile importer."""

from __future__ import annotations

from typing import Any

import click

from process.http_profile_runner import HttpProfileRunnerConfig, run_http_profile_import
from process.new_jersey_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    DISPATCH_URL,
    NEW_JERSEY_ACQUISITION_CONFIG,
    SCHEMA_VERSION,
    SOURCE_KEY,
    bind_new_jersey_provider,
    make_nj_profile_fetcher,
    normalize_nj_physician_license,
)
from process.new_jersey_profile_store import CATEGORIES, IMPORTER, completion, store

RUNNER_CONFIG = HttpProfileRunnerConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    jurisdiction="NJ",
    schema_version=SCHEMA_VERSION,
    agency=AGENCY,
    source_url=DISPATCH_URL,
    coverage_scope=COVERAGE_SCOPE,
    categories=CATEGORIES,
    error_prefix="new_jersey_profile",
    label="New Jersey",
    artifact_root_env="HLTHPRT_NJ_NJHCP_ARTIFACT_ROOT",
    default_artifact_root="/work/new-jersey-njhcp",
    acquisition_config=NEW_JERSEY_ACQUISITION_CONFIG,
    store=store,
    completion=completion,
    normalize_license_fn=normalize_nj_physician_license,
    make_fetcher_fn=make_nj_profile_fetcher,
    bind_response_fn=bind_new_jersey_provider,
)


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire New Jersey NJHCP physician profiles, bind to NPPES, and publish atomically."""
    return await run_http_profile_import(ctx, task, RUNNER_CONFIG)


@click.command(help="Submit the New Jersey NJHCP physician profile cohort through the managed import API.")
def new_jersey_njhcp_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("New Jersey profile imports require the managed import API.")
