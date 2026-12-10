# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resolve bounded dense packets against their immutable source dictionaries."""

import re
from collections import Counter, defaultdict
from decimal import Decimal
from itertools import batched

import meteorjson as orjson
import numpy as np
from sqlalchemy import text

from api.plan_pricing_projection_contract import PlanPricingProjectionUnavailable
from api.plan_pricing_projection_factor_prices import _ORDER_PREFIX, FactorCodePrices, _ordered_occurrences

_REFERENCE = re.compile(r"[0-9a-f]{32}")
_MAX_BIGINT = 2**63 - 1


def _invalid():
    return PlanPricingProjectionUnavailable("pricing factor dense packet or dictionary differs")


def _rates(rates, multiplicities):
    if not rates or not multiplicities or len(rates) != len(multiplicities):
        raise _invalid()
    previous = None
    total = 0
    for rate, count in zip(rates, multiplicities, strict=True):
        if (
            not isinstance(rate, Decimal)
            or not rate.is_finite()
            or rate < 0
            or (previous is not None and rate <= previous)
        ):
            raise _invalid()
        if type(count) is not int or not 1 <= count <= _MAX_BIGINT - total:
            raise _invalid()
        total += count
        previous = rate
    return tuple(zip(rates, multiplicities, strict=True))


async def _admit_price_arrays(session, source_sql, params, budget):
    # The publisher stores these native arrays with STORAGE EXTERNAL. Their
    # stored sizes account for the original uncompressed values before fetching.
    size = await session.scalar(
        text(
            "SELECT coalesce(sum(pg_column_size(negotiated_rates)::bigint + pg_column_size(rate_multiplicities)),0) "
            + source_sql
        ),
        params,
    )
    budget.consume(int(size))
    atoms = await session.scalar(text("SELECT coalesce(sum(cardinality(negotiated_rates)),0) " + source_sql), params)
    budget.consume(0, int(atoms))


async def _dictionary(session, schema, binding, keys, mode, budget):
    is_provider = mode == "provider"
    name = "plan_pricing_factor_set" if is_provider else "plan_pricing_factor_price"
    key = "provider_set_key" if is_provider else "price_key"
    ref_field = "provider_set_ref" if is_provider else "price_set_ref"
    columns = f"{key},CASE WHEN octet_length({ref_field})=32 THEN {ref_field} END"
    if is_provider:
        columns += ",membership_count"
    elif mode == "rates":
        columns += ",negotiated_rates,rate_multiplicities"
    source_sql = f'FROM "{schema}".{name} WHERE binding_ordinal=:ordinal AND {key}=ANY(CAST(:keys AS bigint[]))'
    by_key = {}
    for part in batched(keys, 512):
        parameters_by_name = {"ordinal": binding, "keys": list(part)}
        budget.consume(40 * len(part))
        if mode == "rates":
            await _admit_price_arrays(session, source_sql, parameters_by_name, budget)
        selected = await session.execute(text(f"SELECT {columns} {source_sql}"), parameters_by_name)
        for key_value, ref, *fields in selected:
            if key_value in by_key or not isinstance(ref, str) or not _REFERENCE.fullmatch(ref):
                raise _invalid()
            if is_provider and (type(fields[0]) is not int or fields[0] <= 0):
                raise _invalid()
            by_key[key_value] = (ref, _rates(*fields)) if mode == "rates" else (ref, *fields)
    if by_key.keys() != set(keys):
        raise _invalid()
    return by_key


def _source_order_is_complete(rows):
    # The builder emits each variant's distinct (set, price, source) triples in
    # ascending order. Verify uniqueness across packet boundaries without sorting.
    left, right = rows[:-1], rows[1:]
    greater = np.zeros(len(left), dtype=np.bool_)
    for column in (2, 1, 0, 3):
        greater = (right[:, column] > left[:, column]) | ((right[:, column] == left[:, column]) & greater)
    return bool(greater.all())


def _checked_arrays(facts):
    if not facts.dense_rows or not facts.dense_profiles or facts.profiles or facts.occurrence_count:
        raise _invalid()
    rows = np.concatenate(facts.dense_rows)
    keys = np.concatenate(facts.dense_profiles)
    if (
        len(rows) != facts.header[2]
        or len(keys) != facts.header[1]
        or not np.array_equal(keys, np.unique(rows[:, 0]))
        or not rows[:, 4].all()
        or int(rows[:, 4].sum(dtype=np.uint64)) > facts.header[0]
        or not _source_order_is_complete(rows)
    ):
        raise _invalid()
    return rows, keys


def _profiles(rows, prices, budget):
    by_provider = defaultdict(Counter)
    count_by_provider = Counter()
    for provider, price, _, _, multiplicity in rows:
        key, copies = int(provider), int(multiplicity)
        rates = prices[int(price)][1]
        budget.consume(0, len(rates))
        totals = by_provider[key]
        for rate, count in rates:
            increment = copies * count
            count_by_provider[key] += increment
            if count_by_provider[key] > _MAX_BIGINT:
                raise _invalid()
            if rate not in totals:
                budget.consume(len(str(rate)) + 32)
            totals[rate] += increment
    return {key: tuple(sorted(counts.items())) for key, counts in by_provider.items()}


def _unpack_row(record, facts, providers, prices):
    from api import ptg2_serving as serving

    provider, price, source, variant, count = map(int, record)
    code, fragment, _ = facts.variants[variant]
    ref, provider_count = providers[provider]
    price_ref = prices[price][0]
    occurrence_by_field = dict(
        provider_set_key=provider,
        provider_set_ref=ref,
        price_key=price,
        price_set_ref=price_ref,
        rate_pack_ref=serving._ptg2_manifest_serving_content_hash(code, provider, price_ref),
        source_artifact_key=source,
        provider_count=provider_count,
        group_fragment=None,
        occurrence_multiplicity=count,
        binding_ordinal=facts.ordinal,
    )
    return occurrence_by_field, fragment


async def _occurrences(session, rows, facts, providers, prices, budget, ordinal_by_set):
    fragments_by_text = {fragment: parsed for _, fragment, parsed in facts.variants}
    if len({(code, fragment) for code, fragment, _ in facts.variants}) != len(facts.variants):
        raise _invalid()
    occurrences = []
    ordinal_bytes = len('"occurrence_ordinal":,') + len(str(len(rows)))
    for record in rows:
        occurrence, fragment = _unpack_row(record, facts, providers, prices)
        budget.consume(len(orjson.dumps(occurrence)) + len(fragment.encode()) + ordinal_bytes)
        occurrence["group_fragment"] = fragment
        occurrences.append(occurrence)
    occurrences.sort(key=lambda member: tuple(member[k] for k in _ORDER_PREFIX))
    ordered = await _ordered_occurrences(session, occurrences)
    for index, member in enumerate(ordered):
        if ordinal_by_set is not None:
            key = member["provider_set_key"]
            index = ordinal_by_set[key]
            ordinal_by_set[key] += 1
        member.update(occurrence_ordinal=index, group_fragment=fragments_by_text[member["group_fragment"]])
    return ordered


def _page_rows(rows, facts):
    # Canonical ordering starts with the set key. All rows for lower keys
    # precede this set, regardless of their price references or fragment order.
    selected_keys = list(facts.page.sets[facts.ordinal])
    offsets = np.searchsorted(np.sort(rows[:, 0]), selected_keys)
    ordinal_by_set = dict(zip(selected_keys, map(int, offsets), strict=True))
    rows = rows[np.isin(rows[:, 0], selected_keys)]
    for key, copies in rows[:, (0, 4)]:
        facts.page.admit(facts.ordinal, int(key), int(copies))
    return rows, np.unique(rows[:, 0]), ordinal_by_set


async def decode_dense(session, schema, facts, budget, *, include_profiles, include_occurrences):
    """Expand only the requested outputs and charge their shared per-read allowance."""
    rows, keys = _checked_arrays(facts)
    if include_occurrences and int(rows[:, 3].max()) >= len(facts.variants):
        raise _invalid()
    ordinal_by_set = None
    if facts.page is not None:
        rows, keys, ordinal_by_set = _page_rows(rows, facts)
    price_keys = np.unique(rows[:, 1]).tolist()
    prices = await _dictionary(
        session, schema, facts.ordinal, price_keys, "rates" if include_profiles else "refs", budget
    )
    profiles = _profiles(rows, prices, budget) if include_profiles else {}
    occurrences = ()
    if include_occurrences:
        providers = await _dictionary(session, schema, facts.ordinal, keys.tolist(), "provider", budget)
        occurrences = await _occurrences(session, rows, facts, providers, prices, budget, ordinal_by_set)
    return FactorCodePrices(facts.header[0], profiles, occurrences)
