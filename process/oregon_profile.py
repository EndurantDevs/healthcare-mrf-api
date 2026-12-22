# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Oregon Medical Board (OMB) physician profile importer."""

from __future__ import annotations

from typing import Any

import click

from process.http_profile_runner import HttpProfileRunnerConfig, run_http_profile_import
from process.oregon_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    OREGON_ACQUISITION_CONFIG,
    PORTAL_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    bind_oregon_provider,
    make_or_profile_fetcher,
    normalize_or_physician_license,
)
from process.oregon_profile_store import CATEGORIES, IMPORTER, completion, store

RUNNER_CONFIG = HttpProfileRunnerConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    jurisdiction="OR",
    schema_version=SCHEMA_VERSION,
    agency=AGENCY,
    source_url=PORTAL_URL,
    coverage_scope=COVERAGE_SCOPE,
    categories=CATEGORIES,
    error_prefix="oregon_profile",
    label="Oregon",
    artifact_root_env="HLTHPRT_OR_OMB_ARTIFACT_ROOT",
    default_artifact_root="/work/oregon-omb",
    acquisition_config=OREGON_ACQUISITION_CONFIG,
    store=store,
    completion=completion,
    normalize_license_fn=normalize_or_physician_license,
    make_fetcher_fn=make_or_profile_fetcher,
    bind_response_fn=bind_oregon_provider,
)


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire Oregon OMB physician profiles, bind to NPPES, and publish atomically."""
    return await run_http_profile_import(ctx, task, RUNNER_CONFIG)


@click.command(help="Submit the Oregon OMB physician profile cohort through the managed import API.")
def oregon_omb_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Oregon profile imports require the managed import API.")
