# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Maryland Board of Physicians (MBP) physician profile importer."""

from __future__ import annotations

from typing import Any

import click

from process.http_profile_runner import HttpProfileRunnerConfig, run_http_profile_import
from process.maryland_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    MARYLAND_ACQUISITION_CONFIG,
    PORTAL_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    bind_maryland_provider,
    make_md_profile_fetcher,
    normalize_md_physician_license,
)
from process.maryland_profile_store import CATEGORIES, IMPORTER, completion, store

RUNNER_CONFIG = HttpProfileRunnerConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    jurisdiction="MD",
    schema_version=SCHEMA_VERSION,
    agency=AGENCY,
    source_url=PORTAL_URL,
    coverage_scope=COVERAGE_SCOPE,
    categories=CATEGORIES,
    error_prefix="maryland_profile",
    label="Maryland",
    artifact_root_env="HLTHPRT_MD_MBP_ARTIFACT_ROOT",
    default_artifact_root="/work/maryland-mbp",
    acquisition_config=MARYLAND_ACQUISITION_CONFIG,
    store=store,
    completion=completion,
    normalize_license_fn=normalize_md_physician_license,
    make_fetcher_fn=make_md_profile_fetcher,
    bind_response_fn=bind_maryland_provider,
)


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire Maryland MBP physician profiles, bind to NPPES, and publish atomically."""
    return await run_http_profile_import(ctx, task, RUNNER_CONFIG)


@click.command(help="Submit the Maryland MBP physician profile cohort through the managed import API.")
def maryland_mbp_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Maryland profile imports require the managed import API.")
