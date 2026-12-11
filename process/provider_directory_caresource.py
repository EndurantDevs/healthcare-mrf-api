# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CareSource public FHIR Provider Directory normalization."""

from __future__ import annotations

from typing import Any

from process import provider_directory_priority_health as priority_health

SOURCE_ID = "pdfhir_b627b38e07cae99151baa4b7"


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Count newpatients.fromNetwork as network membership: the publisher names role networks nowhere else."""
    if source_id != SOURCE_ID or resource.get("resourceType") != "PractitionerRole":
        return resource, resource_url
    # shortcut: only relative Organization references are promoted, extend when the publisher sends absolute ones.
    return priority_health.promote_new_patient_networks(resource), resource_url
