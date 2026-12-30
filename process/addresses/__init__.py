# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Modular SQL template builders for unified entity address processing."""

from process.addresses.facility_candidate_sql import (
    FacilityCandidateSqlRequest as FacilityCandidateSqlRequest,
)
from process.addresses.facility_candidate_sql import (
    build_facility_anchor_npi_candidate_sql as build_facility_anchor_npi_candidate_sql,
)
from process.addresses.inference_sql import (
    build_inference_sql as build_inference_sql,
)
from process.addresses.source_select_sql import (
    SourceSelectContext as SourceSelectContext,
)
from process.addresses.source_select_sql import (
    build_source_selects as build_source_selects,
)
from process.addresses.sql_templates import (
    ENTITY_ADDRESS_SQL_DIR as ENTITY_ADDRESS_SQL_DIR,
)
from process.addresses.sql_templates import (
    entity_address_sql_template_paths as entity_address_sql_template_paths,
)
from process.addresses.sql_templates import (
    load_entity_address_sql_template as load_entity_address_sql_template,
)
from process.addresses.sql_templates import (
    render_entity_address_sql as render_entity_address_sql,
)

__all__ = (
    "ENTITY_ADDRESS_SQL_DIR",
    "FacilityCandidateSqlRequest",
    "SourceSelectContext",
    "build_facility_anchor_npi_candidate_sql",
    "build_inference_sql",
    "build_source_selects",
    "entity_address_sql_template_paths",
    "load_entity_address_sql_template",
    "render_entity_address_sql",
)
