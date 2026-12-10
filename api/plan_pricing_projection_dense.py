# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Factor repeated source identities out of dense release price inputs."""

import zlib
from collections import Counter
from dataclasses import dataclass
from hashlib import sha256
from tempfile import TemporaryFile

import meteorjson as orjson
import numpy as np
from sqlalchemy import text

from api import ptg2_db_sidecars as sidecars
from api.plan_pricing_dense_price_dictionary import freeze_prices as _freeze_prices
from api.plan_pricing_projection_factor_generation import charge, close_source_cursors
from api.plan_pricing_projection_factor_storage import _encoded_pages
from api.plan_pricing_projection_v3_code import MAX_CODE_OCCURRENCES
from api.plan_pricing_projection_v3_provider import _binding_ordinal
from api.plan_pricing_projection_v4_occurrence import _rate_occurrence_fragment

DENSE_BINDING_THRESHOLD = MAX_CODE_OCCURRENCES
DENSE_PACKET_ROWS = 8192


def _variant_groups(logical_rows, network_names):
    # The canonical serving merge overlays plan scope on the first physical row.
    first = logical_rows[0]
    common_fields_by_name = {
        **first,
        "source_procedure_name": first.get("source_name"),
        "source_procedure_description": first.get("source_description"),
        "network_names": network_names,
    }
    return Counter(
        _rate_occurrence_fragment(
            {**common_fields_by_name, "plan_id": row.get("plan_id"), "plan_market_type": row.get("plan_market_type")}
        ).decode()
        for row in logical_rows
    )


@dataclass
class DenseCode:
    source_count: int
    variants: list
    rows: np.ndarray

    def select(self, prices, provider_counts):
        """Return nonempty priced tuples and both retained provider-set domains."""
        if not len(self.rows):
            return self.rows, np.empty(0, dtype="<u4"), np.empty(0, dtype="<u4")
        sets, keys = self.rows[:, 0], self.rows[:, 1]
        if sets.max() >= len(provider_counts) or keys.max() >= len(prices) or (provider_counts[sets] < 0).any():
            raise ValueError("pricing projection source dictionary coverage differs")
        priced = prices[keys]
        retained_sets = np.unique(sets[priced])
        selected = self.rows[priced & (provider_counts[sets] > 0)]
        return selected, retained_sets, np.unique(selected[:, 0])


def _compact_code(groups, decoded, network_names, declared):
    """Collapse identical source tuples while retaining group and price multiplicity."""
    variants = []
    chunks = []
    total = 0
    for code_key, logical_rows in groups.items():
        from api import ptg2_serving as serving

        records = decoded[code_key]
        if len(records) != serving._manifest_code_group_rate_count(logical_rows):
            raise ValueError("pricing projection dense source coverage differs")
        total += len(records) * len(logical_rows)
        if not records:
            continue
        triples = np.array(records, dtype="<u4")
        unique, counts = np.unique(triples, axis=0, return_counts=True)
        for fragment, copies in sorted(_variant_groups(logical_rows, network_names).items()):
            chunk = np.empty((len(unique), 5), dtype="<u4")
            chunk[:, :3] = unique
            chunk[:, 3] = len(variants)
            chunk[:, 4] = counts * copies
            variants.append((int(code_key), fragment))
            chunks.append(chunk)
    if total != declared:
        raise ValueError("pricing factor source occurrence count differs")
    rows = np.concatenate(chunks) if chunks else np.empty((0, 5), dtype="<u4")
    return DenseCode(total, variants, rows)


def _source_pages(binding):
    """Group small codes without exceeding one large code's occurrence allowance."""
    from api import ptg2_serving as serving

    page_entries = []
    physical_keys = occurrences = 0
    for identity in sorted(binding.code_rows_by_identity):
        source_rows = binding.code_rows_by_identity[identity]
        declared = serving._declared_geo_rate_count(source_rows)
        if declared > MAX_CODE_OCCURRENCES:
            raise ValueError("pricing projection code occurrence bound exceeded")
        groups = serving._manifest_code_rows_by_key(source_rows)
        key_count = max(1, len(groups))
        if page_entries and (physical_keys + key_count > 64 or occurrences + declared > MAX_CODE_OCCURRENCES):
            yield page_entries, occurrences
            page_entries = []
            physical_keys = occurrences = 0
        page_entries.append((identity, groups, declared))
        physical_keys += key_count
        occurrences += declared
    if page_entries:
        yield page_entries, occurrences


async def _read_dense_codes(session, binding):
    from api import ptg2_serving as serving

    tables = binding.serving_tables
    for page, occurrences in _source_pages(binding):
        decoded = await sidecars.lookup_forward_occurrences_batch_from_db(
            session,
            (key for _, groups, _ in page for key in groups),
            max_occurrences=occurrences,
            shared_snapshot_key=serving._required_shared_snapshot_key(tables),
            source_count=serving._required_source_count(tables),
            schema_name=serving._payload_schema(tables),
            **serving._version_three_forward_lookup_hints(tables),
        )
        await close_source_cursors(session)
        for identity, groups, declared in page:
            yield identity, _compact_code(groups, decoded, tables.network_names or [], declared)
        del decoded


def _binary_packets(ordinal, identity, kind, array):
    for start in range(0, len(array), DENSE_PACKET_ROWS):
        block = array[start : start + DENSE_PACKET_ROWS]
        raw = block.tobytes()
        payload = zlib.compress(raw, 1)
        yield (
            *identity,
            ordinal,
            kind,
            start // DENSE_PACKET_ROWS,
            len(block),
            len(raw),
            sha256(payload).digest(),
            payload,
        )


def dense_packets(ordinal, identity, code, rows, selected):
    """Encode the authorized code variants, set keys and exact source multiplicities."""
    header_rows = [(code.source_count, len(selected), len(rows))]
    for kind, records in (("header", header_rows), ("variant", code.variants if len(rows) else ())):
        for index, (count, size, payload) in enumerate(_encoded_pages(records)):
            yield (*identity, ordinal, kind, index, count, size, sha256(payload).digest(), payload)
    yield from _binary_packets(ordinal, identity, "dense_profile", selected)
    yield from _binary_packets(ordinal, identity, "dense_rows", rows)


async def _provider_counts(session, binding, allowed_bytes):
    from api import ptg2_serving as serving

    tables = binding.serving_tables
    table = serving._shared_v3_provider_set_table(tables)
    params_by_name = {"key": serving._required_shared_snapshot_key(tables)}
    high = await session.scalar(
        text(f"SELECT max(provider_set_key) FROM {table} WHERE snapshot_key=:key"), params_by_name
    )
    size = int(high) + 1 if high is not None else 0
    charge(size * 8, allowed_bytes)
    result = np.full(size, -1, dtype=np.int64)
    stream = await session.stream(
        text(f"""SELECT provider_set_key,provider_count FROM {table}
        WHERE snapshot_key=:key ORDER BY provider_set_key""").execution_options(yield_per=8192),
        params_by_name,
    )
    try:
        async for part in stream.partitions(8192):
            keys, counts = np.array(part, dtype=np.int64).T
            if (keys < 0).any() or (counts < 0).any() or (result[keys] != -1).any():
                raise ValueError("pricing factor source provider dictionary differs")
            result[keys] = counts
    finally:
        await stream.close()
    return result


async def _spool_codes(session, binding, spool, used, byte_limit, geometry_bytes):
    positions_by_code = {}
    price_count = used.size
    async for identity, code in _read_dense_codes(session, binding):
        if code.rows.size:
            keys = code.rows[:, 1]
            if keys.max() >= price_count:
                raise ValueError("pricing projection price source key is invalid")
            used[keys] = True
        variants = orjson.dumps(code.variants)
        packed = zlib.compress(code.rows.tobytes(), 1)
        offset = spool.tell()
        charge(offset + len(packed) + len(variants) + geometry_bytes, byte_limit)
        spool.write(variants)
        spool.write(packed)
        positions_by_code[identity] = (offset, len(variants), len(packed), code.source_count, len(code.rows))
    return positions_by_code


def _spooled_codes(spool, positions_by_code):
    for identity, (offset, metadata_size, packed_size, source_count, row_count) in positions_by_code.items():
        spool.seek(offset)
        variants = orjson.loads(spool.read(metadata_size))
        tuples = np.frombuffer(zlib.decompress(spool.read(packed_size)), dtype="<u4").reshape(row_count, 5)
        yield identity, DenseCode(source_count, variants, tuples)


async def store_dense_binding(session, output, binding, geometry):
    """Retain the complete compact occurrence stream using one shared price dictionary."""
    from api import ptg2_serving as serving

    ordinal = _binding_ordinal(binding)
    price_count = serving._version_three_page_price_lookup_hints(binding.serving_tables)["price_dictionary_item_count"]
    charge(price_count * 2, output.limits.candidate_bytes)
    used = np.zeros(price_count, dtype=np.bool_)
    provider_counts = await _provider_counts(session, binding, output.limits.candidate_bytes)
    priced_codes = set()
    with TemporaryFile() as spool:
        positions_by_code = await _spool_codes(
            session, binding, spool, used, output.limits.candidate_bytes, geometry.spool.tell()
        )
        retained = await _freeze_prices(
            session, output.driver, output.schema, binding, used, output.state, output.limits, output.counts
        )
        for identity, code in _spooled_codes(spool, positions_by_code):
            selected, retained_sets, profile_sets = code.select(retained, provider_counts)
            geometry.add_sets(identity, ordinal, retained_sets, profile_sets)
            output.counts["source_occurrence_count"] += code.source_count
            output.counts["rate_profile_count"] += len(profile_sets)
            output.counts["rate_occurrence_count"] += len(selected)
            if len(profile_sets):
                priced_codes.add(identity)
            await output.packets(dense_packets(ordinal, identity, code, selected, profile_sets), geometry)
    return set(positions_by_code), priced_codes
