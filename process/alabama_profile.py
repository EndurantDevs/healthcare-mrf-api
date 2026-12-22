# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Alabama Board of Medical Examiners physician profile importer."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import click

from process.alabama_profile_acquisition import acquire_alabama_roster_csv
from process.alabama_profile_rows import (
    AGENCY,
    ALABAMA_ROSTER_CONFIG,
    COVERAGE_SCOPE,
    ROSTER_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    bind_alabama_provider,
    build_alabama_binding_context,
    parse_alabama_roster,
)
from process.alabama_profile_store import CATEGORIES, IMPORTER, completion, store
from process.socrata_profile_runner import (
    SocrataRunnerConfig,
    resolve_socrata_artifact_root,
    run_socrata_profile_import,
)

RUNNER_CONFIG = SocrataRunnerConfig(
    importer=IMPORTER,
    source_key=SOURCE_KEY,
    jurisdiction="AL",
    schema_version=SCHEMA_VERSION,
    agency=AGENCY,
    roster_url=ROSTER_URL,
    coverage_scope=COVERAGE_SCOPE,
    categories=CATEGORIES,
    error_prefix="alabama_profile",
    label="Alabama",
    artifact_root_env="HLTHPRT_AL_ALBME_ARTIFACT_ROOT",
    default_artifact_root="/work/alabama-albme",
    socrata_config=ALABAMA_ROSTER_CONFIG,
    store=store,
    completion=completion,
    parse_roster_fn=parse_alabama_roster,
    build_binding_context_fn=build_alabama_binding_context,
    bind_provider_fn=bind_alabama_provider,
    acquire_rows_fn=acquire_alabama_roster_csv,
)


def _artifact_root() -> Path:
    return resolve_socrata_artifact_root(
        RUNNER_CONFIG.artifact_root_env,
        RUNNER_CONFIG.default_artifact_root,
        RUNNER_CONFIG.error_prefix,
    )


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire active Alabama ALBME physician profiles, bind to NPPES, and publish atomically."""
    return await run_socrata_profile_import(ctx, task, RUNNER_CONFIG)


@click.command(help="Submit the Alabama ALBME physician profile cohort through the managed import API.")
def alabama_albme_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Alabama profile imports require the managed import API.")
