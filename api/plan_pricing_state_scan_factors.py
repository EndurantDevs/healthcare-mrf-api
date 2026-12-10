# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bound factorized pricing lookups to one authorized NPI page."""

from collections import Counter, defaultdict

from sqlalchemy import text

from api.plan_pricing_projection_factor_storage import factor_schema, read_code_facts
from api.plan_pricing_state_scan_contract import (
    STATE_SCAN_PROVIDER_MEMBERSHIP_LIMIT,
    STATE_SCAN_RATE_OCCURRENCE_LIMIT,
    PlanPricingStateScanBudgetExceeded,
)


class PageOccurrences:
    """Reserve each selected occurrence once per matching NPI before expanding its source fragment."""

    def __init__(self, memberships):
        self.sets = defaultdict(Counter)
        for _, binding, key in memberships:
            self.sets[binding][key] += 1
        self.remaining = STATE_SCAN_RATE_OCCURRENCE_LIMIT

    def admit(self, binding, key, multiplicity):
        """Charge all page memberships that will receive this complete occurrence."""
        matches = self.sets[binding][key]
        self.remaining -= matches * multiplicity
        if self.remaining < 0:
            raise PlanPricingStateScanBudgetExceeded("state scan page exceeds its complete rate-group budget")
        return bool(matches)


class StateScanFactorReader:
    def __init__(self, session, projection_id, binding_ordinals, code_identity):
        self.session = session
        self.projection_id = projection_id
        self.schema = factor_schema(projection_id)
        self.binding_ordinals = tuple(binding_ordinals)
        self.code_identity = code_identity

    async def _memberships(self, npis):
        # LIMIT is inside the correlated subquery and again over the page. A
        # shared factor reached twice still identifies just one matching set.
        query = text(f"""
            SELECT selected.npi, membership.binding_ordinal, membership.provider_set_key
            FROM unnest(CAST(:npis AS bigint[])) selected(npi)
            CROSS JOIN LATERAL (
                SELECT provider.binding_ordinal, candidate.provider_set_key
                FROM "{self.schema}".plan_pricing_factor_provider provider
                CROSS JOIN LATERAL (
                    SELECT sets.provider_set_key
                    FROM "{self.schema}".plan_pricing_factor_set sets
                    WHERE sets.binding_ordinal = provider.binding_ordinal
                      AND sets.factors && provider.factors
                    LIMIT :sentinel
                ) candidate
                WHERE provider.npi = selected.npi
                  AND provider.binding_ordinal = ANY(CAST(:bindings AS integer[]))
                LIMIT :sentinel
            ) membership
            LIMIT :sentinel
        """)
        membership_result = await self.session.execute(
            query,
            {
                "npis": list(npis),
                "bindings": list(self.binding_ordinals),
                "sentinel": STATE_SCAN_PROVIDER_MEMBERSHIP_LIMIT + 1,
            },
        )
        matched_memberships = membership_result.all()
        if len(matched_memberships) > STATE_SCAN_PROVIDER_MEMBERSHIP_LIMIT:
            raise PlanPricingStateScanBudgetExceeded("state scan page exceeds its provider-membership budget")
        return matched_memberships

    async def read_occurrences(self, npis):
        """Collect complete rate occurrences within the authorized page budgets."""
        memberships = await self._memberships(npis)
        page = PageOccurrences(memberships)
        facts = await read_code_facts(
            self.session, self.projection_id, self.code_identity, page.sets, include_profiles=False, page=page
        )
        by_set = defaultdict(list)
        for binding, prices in facts.items():
            for occurrence in prices.occurrences:
                by_set[binding, occurrence["provider_set_key"]].append(occurrence)
        return [{**row, "npi": npi} for npi, binding, key in memberships for row in by_set[binding, key]]
