# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider Directory SQL template rendering, profile SQL contracts, and proof scope."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from process import provider_directory_profile as profile_artifact
from process.importers.provider_directory.compat import monolith_override
from process.importers.provider_directory.sql_templates.schema_constants import LINKED_REFERENCE_FIELDS

__all__ = (
    "_PROFILE_AFFECTED_NPI_DELTA_SQL_CONTRACT",
    "_PROFILE_AFFECTED_NPI_SOURCE_SQL_CONTRACT",
    "_PROFILE_COPY_EVIDENCE_SQL_CONTRACT",
    "_PROFILE_COPY_PROFILES_SQL_CONTRACT",
    "_PROFILE_DELTA_INSERT_SQL_CONTRACT",
    "_PROFILE_EVIDENCE_COUNT_SQL_CONTRACT",
    "_PROFILE_EVIDENCE_INSERT_SQL_CONTRACT",
    "_PROFILE_INSERT_SQL_CONTRACT",
    "_provider_directory_proof_resource_scope",
    "_render_provider_directory_sql",
)


def _render_provider_directory_sql(
    filename: str,
    replacements_by_token: dict[str, Any],
) -> str:
    """Render one Provider Directory SQL template with legacy framing."""
    profile_mod = monolith_override("profile_artifact", profile_artifact)
    return "\n" + profile_mod._render_sql_template(filename, replacements_by_token) + "    "


_PROFILE_EVIDENCE_INSERT_SQL_CONTRACT = profile_artifact.profile_evidence_insert_sql
_PROFILE_EVIDENCE_COUNT_SQL_CONTRACT = profile_artifact.profile_evidence_count_sql
_PROFILE_INSERT_SQL_CONTRACT = profile_artifact.profile_insert_sql
_PROFILE_DELTA_INSERT_SQL_CONTRACT = profile_artifact.profile_delta_insert_sql
_PROFILE_COPY_EVIDENCE_SQL_CONTRACT = profile_artifact.copy_existing_evidence_sql
_PROFILE_COPY_PROFILES_SQL_CONTRACT = profile_artifact.copy_unaffected_profiles_sql
_PROFILE_AFFECTED_NPI_SOURCE_SQL_CONTRACT = profile_artifact.affected_npi_source_insert_sql
_PROFILE_AFFECTED_NPI_DELTA_SQL_CONTRACT = profile_artifact.affected_npi_delta_insert_sql


def _provider_directory_proof_resource_scope(
    selected_resources: Iterable[str],
) -> tuple[str, ...]:
    """Return crawl roots plus the one-hop linked families they may retain."""
    proof_resources = set(selected_resources)
    for resource_type in tuple(proof_resources):
        linked_reference_fields = monolith_override("LINKED_REFERENCE_FIELDS", LINKED_REFERENCE_FIELDS)
        proof_resources.update(linked_reference_fields.get(resource_type, {}))
    return tuple(sorted(proof_resources))
