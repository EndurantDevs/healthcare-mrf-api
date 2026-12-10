# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Hydrate the selected source price dictionary once in each key order."""

from collections import Counter
from dataclasses import dataclass
from decimal import Decimal
from itertools import chain, groupby

import meteorjson as orjson
import numpy as np

from api import ptg2_db_sidecars as sidecars
from api.plan_pricing_projection_factor_generation import charge, close_source_cursors, copy_records
from api.plan_pricing_projection_v3_code import _preflight_binding_price_memberships
from api.plan_pricing_projection_v3_price import (
    MAX_CODE_STAGED_PRICE_ATOMS,
    MAX_PRICE_HYDRATION_ATOMS,
    _exact_numeric_rates,
)
from api.plan_pricing_projection_v3_provider import _binding_ordinal
from process.ptg_parts.ptg2_manifest_artifacts import ManifestReadLimitError


@dataclass
class _Staging:
    driver: object
    schema: str
    byte_limit: int
    selected_bytes: int = 0
    pages: int = 0
    price_window: int = -1
    window_atoms: int = 0

    async def create(self):
        """Create private working relations inside the current candidate transaction."""
        await self.driver.execute(f'''CREATE TABLE "{self.schema}".price_memberships (
            page integer NOT NULL, price_key bigint NOT NULL, ref text NOT NULL,
            atoms bigint[] NOT NULL, PRIMARY KEY(page,price_key))''')
        await self.driver.execute(f'CREATE TABLE "{self.schema}".selected_atoms (atom_key bigint PRIMARY KEY)')
        await self.driver.execute(
            f'CREATE TABLE "{self.schema}".atom_rates (atom_key bigint PRIMARY KEY, rate text NOT NULL)'
        )

    async def drop(self):
        """Remove working data before the complete named generation is published."""
        await self.driver.execute(
            f'DROP TABLE "{self.schema}".price_memberships, "{self.schema}".selected_atoms, "{self.schema}".atom_rates'
        )

    async def add(self, keys, refs, memberships):
        """Keep ordered memberships and index their distinct source atoms once."""
        rows = [(self.pages, key, refs[key], memberships[key]) for key in keys]
        for window, grouped in groupby(rows, key=lambda row: row[1] // 2048):
            if self.price_window != window:
                self.price_window, self.window_atoms = window, 0
            self.window_atoms += sum(len(row[3]) for row in grouped)
            if self.window_atoms > MAX_CODE_STAGED_PRICE_ATOMS:
                raise ValueError("pricing projection staged price-atom bound exceeded")
        self.selected_bytes += sum(32 + len(ref) + 8 * len(atoms) for _, _, ref, atoms in rows)
        charge(self.selected_bytes, self.byte_limit)
        await copy_records(self.driver, self.schema, "price_memberships", ("page", "price_key", "ref", "atoms"), rows)
        selected = sorted(set(chain.from_iterable(memberships.values())))
        await self.driver.execute(
            f'''INSERT INTO "{self.schema}".selected_atoms
            SELECT unnest($1::bigint[]) ON CONFLICT DO NOTHING''',
            selected,
        )
        self.pages += 1


async def _membership_pages(session, tables, keys, bits):
    from api import ptg2_serving as serving

    pending_batches = [keys]
    while pending_batches:
        batch = pending_batches.pop()
        try:
            memberships = await serving._version_three_price_memberships(
                session, tables, batch, bits, None, maximum_selected_atom_count=MAX_PRICE_HYDRATION_ATOMS
            )
        except ManifestReadLimitError:
            if len(batch) == 1:
                raise
            midpoint = len(batch) // 2
            pending_batches.extend((batch[midpoint:], batch[:midpoint]))
            continue
        finally:
            await close_source_cursors(session)
        yield batch, memberships


async def _stage_memberships(session, stage, binding, used, state):
    from api import ptg2_serving as serving

    tables = binding.serving_tables
    bits = serving._version_three_atom_key_bits(tables)
    options = serving._version_three_page_price_lookup_hints(tables)
    span = serving._required_price_cache_span(tables.price_key_block_span, "price_key_block_span")
    width = min(span * 64, MAX_PRICE_HYDRATION_ATOMS)
    for offset in range(0, used.size, width):
        keys = (np.flatnonzero(used[offset : offset + width]) + offset).tolist()
        if not keys:
            continue
        refs = await sidecars.lookup_price_ids_from_db(
            session,
            keys,
            shared_snapshot_key=serving._required_shared_snapshot_key(tables),
            schema_name=serving._payload_schema(tables),
            **options,
        )
        by_ref = {ref: key for key, ref in refs.items()}
        if refs.keys() != set(keys) or len(by_ref) != len(keys):
            raise ValueError("pricing projection price identity is inconsistent")
        await _preflight_binding_price_memberships(
            session, state, binding, by_ref, sidecars._preflight_price_membership_aliases_from_db
        )
        await close_source_cursors(session)
        async for part, memberships in _membership_pages(session, tables, keys, bits):
            await stage.add(part, refs, memberships)


async def _validate_attributes(session, tables, atoms, known, byte_limit):
    from api import ptg2_serving as serving

    selected, _ = serving._required_version_three_dictionary_keys(
        atoms, serving._ptg2_price_atom_attr_specs(), serving._version_three_price_atom_constants(tables)
    )
    missing = selected - known
    if missing:
        charge((len(known) + len(missing)) * 128, byte_limit)
        rows = await serving._version_three_dictionary_query(session, tables, missing)
        serving._decoded_version_three_dictionary_values(rows, missing, None)
        known.update(missing)


async def _stage_rates(session, stage, tables):
    from api import ptg2_serving as serving

    bits = serving._version_three_atom_key_bits(tables)
    span = serving._required_price_cache_span(tables.atom_key_block_span, "atom_key_block_span")
    last_key = -1
    attributes = set()
    while rows := await stage.driver.fetch(
        f'''SELECT atom_key FROM "{stage.schema}".selected_atoms
            WHERE atom_key>$1 ORDER BY atom_key LIMIT 16384''',
        last_key,
    ):
        for _, group in groupby((row[0] for row in rows), key=lambda key: key // (span * 32)):
            keys = tuple(group)
            atoms = await serving._version_three_price_atoms(session, tables, keys, bits, None)
            await _validate_attributes(session, tables, atoms, attributes, stage.byte_limit)
            prices = [
                (key, str(_exact_numeric_rates(({"negotiated_rate": atoms[key].negotiated_rate},))[0])) for key in keys
            ]
            await copy_records(stage.driver, stage.schema, "atom_rates", ("atom_key", "rate"), prices)
            await close_source_cursors(session)
        last_key = rows[-1][0]


async def _write_page(stage, page, ordinal, retained, state, counts):
    price_rows = await stage.driver.fetch(
        f'''SELECT price_key,ref,atoms FROM "{stage.schema}".price_memberships
        WHERE page=$1 ORDER BY price_key''',
        page,
    )
    keys = sorted({key for _, _, atoms in price_rows for key in atoms})
    rate_by_atom = {
        key: Decimal(raw)
        for key, raw in await stage.driver.fetch(
            f'SELECT atom_key,rate FROM "{stage.schema}".atom_rates WHERE atom_key=ANY($1::bigint[])', keys
        )
    }
    if rate_by_atom.keys() != set(keys):
        raise ValueError("pricing projection price hydration is incomplete")
    price_records = []
    for key, ref, atoms in price_rows:
        sorted_rates, multiplicities = zip(*sorted(Counter(rate_by_atom[atom] for atom in atoms).items()), strict=True)
        retained[key] = True
        price_records.append((ordinal, key, ref, sorted_rates, multiplicities))
        state.content_digest.update(orjson.dumps([ordinal, key, ref, list(map(str, sorted_rates)), multiplicities]))
        counts["price_dictionary_atoms"] += len(sorted_rates)
    counts["price_dictionary_rows"] += len(price_records)
    charge(counts["price_dictionary_atoms"] * 16, stage.byte_limit)
    await copy_records(
        stage.driver,
        stage.schema,
        "plan_pricing_factor_price",
        ("binding_ordinal", "price_key", "price_set_ref", "negotiated_rates", "rate_multiplicities"),
        price_records,
    )


async def freeze_prices(session, driver, schema, binding, used, state, limits, counts):
    """Reuse shared atoms across all selected prices without expanding release occurrences."""
    from api import ptg2_serving as serving

    serving._require_strict_shared_v3(binding.serving_tables)
    stage = _Staging(driver, schema, limits.candidate_bytes)
    await stage.create()
    await _stage_memberships(session, stage, binding, used, state)
    await _stage_rates(session, stage, binding.serving_tables)
    retained = np.zeros(used.size, dtype=np.bool_)
    for page in range(stage.pages):
        await _write_page(stage, page, _binding_ordinal(binding), retained, state, counts)
    await stage.drop()
    return retained
