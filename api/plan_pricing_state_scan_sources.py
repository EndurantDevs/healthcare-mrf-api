# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Choose a qualifying office before a statewide pricing identity page."""

import meteorjson as orjson

from api import plan_pricing_projection_contract as contract
from api.network_address_scope import scoped_address_relation_sql
from api.npi_address_score_helpers import _non_overlapping_facility_ownership_sql
from api.plan_pricing_projection_contract import PlanPricingProjectionUnavailable
from api.plan_pricing_projection_source import projection_provider_rows_for_npis
from api.pricing_address_source_filter import office_filter_sql


def state_source_count_sql(minimum, minimum_score=0, *, ownership_clause: str | None = None):
    """Use the same assured office population as the bounded address hydration."""
    predicate = office_filter_sql(minimum, minimum_score, require_evidence=True)
    relation = scoped_address_relation_sql(f"{contract.SCHEMA}.entity_address_unified", location_lookup=True)
    guard_sql = (
        f"AND {_non_overlapping_facility_ownership_sql('source_address', relation)}"
        if ownership_clause is None
        else ownership_clause
    )
    return f"""AND EXISTS (
        SELECT 1 FROM {relation} source_address
         WHERE source_address.npi = provider_state.npi
           AND {predicate}
           {guard_sql}
           AND source_address.type IN ('primary','secondary','practice','site')
           AND COALESCE(source_address.zip5, LEFT(source_address.postal_code, 5)) ~ '^[0-9]{{5}}$'
           AND (CASE
                WHEN UPPER(BTRIM(COALESCE(source_address.state_name, ''))) ~ '^[A-Z]{{2}}$'
                THEN UPPER(BTRIM(source_address.state_name))
                ELSE UPPER(BTRIM(source_address.state_code)) END) = :state
    )"""


async def qualifying_state_fragments(session, selected_rows, state, minimum_sources, *, minimum_score=0):
    """Retain frozen provider facts while replacing its office with the qualified choice."""
    npis = tuple(int(row["npi"]) for row in selected_rows)
    options = {"address_state": state, "min_address_score": minimum_score} if minimum_score else {}
    rows_by_npi = await projection_provider_rows_for_npis(session, npis, min_address_sources=minimum_sources, **options)
    fragments_by_npi = {}
    for row in selected_rows:
        npi = int(row["npi"])
        choices = [
            address
            for address in rows_by_npi.get(npi, ())
            if address.get("state") == state and address.get("state_address_rank") == 1
        ]
        if len(choices) != 1:
            raise PlanPricingProjectionUnavailable("qualifying state-scan office is unavailable")
        fragment = orjson.loads(row["provider_fragment"])
        provider = fragment["provider"]
        for field in (
            "state",
            "city",
            "zip5",
            "location_hash",
            "location_source",
            "location_confidence_code",
            "address_payload",
        ):
            provider[field] = choices[0][field]
        fragments_by_npi[npi] = orjson.dumps(fragment)
    return fragments_by_npi
