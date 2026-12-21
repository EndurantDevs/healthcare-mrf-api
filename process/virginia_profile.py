# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Virginia Board of Medicine physician profile importer."""

from __future__ import annotations

from typing import Any

import click

from process.http_profile_acquisition import make_direct_get_fetcher
from process.http_profile_runner import HttpProfileRunnerConfig, run_http_profile_import
from process.virginia_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    SCHEMA_VERSION,
    SOURCE_KEY,
    SOURCE_URL,
    VIRGINIA_ACQUISITION_CONFIG,
    bind_virginia_provider,
    build_va_profile_url,
    normalize_va_physician_license,
)
from process.virginia_profile_store import CATEGORIES, IMPORTER, completion, store

RUNNER_CONFIG = HttpProfileRunnerConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    jurisdiction="VA",
    schema_version=SCHEMA_VERSION,
    agency=AGENCY,
    source_url=SOURCE_URL,
    coverage_scope=COVERAGE_SCOPE,
    categories=CATEGORIES,
    error_prefix="virginia_profile",
    label="Virginia",
    artifact_root_env="HLTHPRT_VA_BOM_ARTIFACT_ROOT",
    default_artifact_root="/work/virginia-bom",
    acquisition_config=VIRGINIA_ACQUISITION_CONFIG,
    store=store,
    completion=completion,
    normalize_license_fn=normalize_va_physician_license,
    make_fetcher_fn=lambda: make_direct_get_fetcher(VIRGINIA_ACQUISITION_CONFIG, build_va_profile_url),
    bind_response_fn=bind_virginia_provider,
)


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire Virginia Board of Medicine physician profiles, bind to NPPES, and publish atomically."""
    return await run_http_profile_import(ctx, task, RUNNER_CONFIG)


@click.command(help="Submit the Virginia Board of Medicine physician profile cohort through the managed import API.")
def virginia_bom_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Virginia profile imports require the managed import API.")
