# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Kansas State Board of Healing Arts (KSBHA) physician profile importer."""

from __future__ import annotations

from typing import Any

import click

from process.http_profile_runner import HttpProfileRunnerConfig, run_http_profile_import
from process.kansas_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    KANSAS_ACQUISITION_CONFIG,
    PORTAL_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    bind_kansas_provider,
    make_ks_profile_fetcher,
    normalize_ks_physician_license,
)
from process.kansas_profile_store import CATEGORIES, IMPORTER, completion, store

RUNNER_CONFIG = HttpProfileRunnerConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    jurisdiction="KS",
    schema_version=SCHEMA_VERSION,
    agency=AGENCY,
    source_url=PORTAL_URL,
    coverage_scope=COVERAGE_SCOPE,
    categories=CATEGORIES,
    error_prefix="kansas_profile",
    label="Kansas",
    artifact_root_env="HLTHPRT_KS_KSBHA_ARTIFACT_ROOT",
    default_artifact_root="/work/kansas-ksbha",
    acquisition_config=KANSAS_ACQUISITION_CONFIG,
    store=store,
    completion=completion,
    normalize_license_fn=normalize_ks_physician_license,
    make_fetcher_fn=make_ks_profile_fetcher,
    bind_response_fn=bind_kansas_provider,
)


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire Kansas KSBHA physician profiles, bind to NPPES, and publish atomically."""
    return await run_http_profile_import(ctx, task, RUNNER_CONFIG)


@click.command(help="Submit the Kansas KSBHA physician profile cohort through the managed import API.")
def kansas_ksbha_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Kansas profile imports require the managed import API.")
