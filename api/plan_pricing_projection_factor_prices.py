# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read exact prices and occurrence lineage once per admitted code and binding."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from decimal import Decimal
from itertools import groupby

from sqlalchemy import text

from api import plan_pricing_projection_v3_code as code_model
from api import plan_pricing_projection_v3_price as price_model
from api.plan_pricing_projection_v3_provider import _binding_ordinal, _provider_set_ids_by_key
from api.plan_pricing_projection_v4_occurrence import rate_occurrence_rows
from api.ptg2_db_sidecars import _preflight_price_membership_aliases_from_db


@dataclass(frozen=True)
class FactorCodePrices:
    source_occurrences: int
    rates_by_set: dict[int, tuple[tuple[Decimal, int], ...]]
    occurrences: tuple[dict, ...]
    source_priced_sets: tuple[int, ...] = ()


_ORDER_PREFIX = (
    "provider_set_key",
    "provider_set_ref",
    "price_key",
    "price_set_ref",
    "rate_pack_ref",
    "source_artifact_key",
)


async def _ordered_occurrences(session, rows):
    groups = [list(group) for _, group in groupby(rows, key=lambda row: tuple(row[k] for k in _ORDER_PREFIX))]
    tied_fragments = sorted({row["group_fragment"] for group in groups if len(group) > 1 for row in group})
    if tied_fragments:
        ordered = await session.scalars(
            text("""SELECT fragment FROM unnest(CAST(:fragments AS text[])) fragment
            ORDER BY fragment::jsonb::text"""),
            {"fragments": tied_fragments},
        )
        position_by_fragment = {fragment: position for position, fragment in enumerate(ordered)}
        for group in groups:
            if len(group) > 1:
                group.sort(key=lambda row: position_by_fragment[row["group_fragment"]])
    return tuple(row for group in groups for row in group)


async def read_code_prices(session, state, binding, identity):
    """Preserve canonical alias checks, price multiplicities and source grouping."""
    from api import ptg2_serving as serving

    inputs = await code_model._bounded_binding_code_input(session, binding, identity, code_model._binding_code_rows)
    if inputs is None:
        return FactorCodePrices(0, {}, ())
    _, source_rows, occurrences, price_keys = inputs
    span = await code_model._preflight_binding_price_memberships(
        session, state, binding, price_keys, _preflight_price_membership_aliases_from_db
    )
    rates_by_set, retained = await _priced_sets(session, binding, price_keys, span, occurrences)
    set_ids = _provider_set_ids_by_key(source_rows, set(rates_by_set))
    metadata = await serving._provider_set_metadata_for_ids(session, binding.serving_tables, set_ids.values())
    if len(metadata) != len(set_ids) or any(
        ref not in metadata or metadata[ref].provider_set_key != key or metadata[ref].provider_count < 0
        for key, ref in set_ids.items()
    ):
        raise ValueError("pricing projection provider membership metadata is incomplete")
    nonempty_keys = {key for key, ref in set_ids.items() if metadata[ref].provider_count > 0}
    return FactorCodePrices(
        len(source_rows),
        {key: tuple(sorted(counts.items())) for key, counts in rates_by_set.items() if key in nonempty_keys},
        await _ordered_occurrences(
            session,
            (
                occurrence
                for occurrence in rate_occurrence_rows(serving, _binding_ordinal(binding), source_rows, retained)
                if occurrence["provider_set_key"] in nonempty_keys
            ),
        ),
        tuple(sorted(set_ids)),
    )


async def _priced_sets(session, binding, price_keys, span, occurrences):
    rates_by_ref = {}

    async def retain(_session, _ordinal, rates_by_id):
        """Keep exact price frequencies by source identity."""
        from api.plan_pricing_projection_factor_generation import close_source_cursors

        await close_source_cursors(session)
        rates_by_ref.update((key, Counter(rates)) for key, rates in rates_by_id.items())

    retained, _ = await price_model._stage_binding_price_rates(
        session, binding, price_keys, block_span=span, insert_price_rates=retain
    )
    rates_by_set = defaultdict(Counter)
    rate_values = 0
    for (provider_set, price_ref), count in code_model._retained_occurrences(occurrences, retained).items():
        price_frequencies = rates_by_ref[price_ref]
        rate_values += len(price_frequencies)
        if rate_values > code_model.MAX_CODE_RATE_PROFILE_WORK_ROWS:
            raise ValueError("pricing projection rate-profile work bound exceeded")
        for rate, multiplicity in price_frequencies.items():
            rates_by_set[provider_set][rate] += count * multiplicity
    return rates_by_set, retained
