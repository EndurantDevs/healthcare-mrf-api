# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded packets for exact rate profiles and source lineage in named pricing snapshots."""

import re
import zlib
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from itertools import batched, groupby
from operator import itemgetter

import meteorjson as orjson
import numpy as np
from sqlalchemy import text

from api.plan_pricing_projection_contract import (
    FACTOR_CONTRACT as FACTOR_CONTRACT,
)
from api.plan_pricing_projection_contract import (
    HEX_DIGEST,
    PlanPricingProjectionUnavailable,
)
from api.plan_pricing_projection_factor_prices import FactorCodePrices
from api.plan_pricing_projection_v3_code import MAX_CODE_RATE_PROFILE_WORK_ROWS

MAX_PACKET_BYTES = 1024 * 1024
MAX_PACKET_RECORDS = 256
_REF = re.compile(r"[0-9a-f]{32}")
MAX_READ_BYTES = 256 * 1024 * 1024
_OCCURRENCE_FIELDS = (
    "provider_set_key",
    "provider_set_ref",
    "price_key",
    "price_set_ref",
    "rate_pack_ref",
    "source_artifact_key",
    "provider_count",
    "group_fragment",
    "occurrence_multiplicity",
)


def factor_schema(projection_id):
    """Derive the published schema name from a complete projection identifier."""
    if not isinstance(projection_id, str) or not HEX_DIGEST.fullmatch(projection_id):
        raise ValueError("pricing projection identity is invalid")
    return "pricing_v5_" + projection_id[:48]


def _encoded_pages(records):
    """Bound both raw and encoded allocations, even for one large source fragment."""
    for batch in batched(records, MAX_PACKET_RECORDS):
        pending_batches = [batch]
        while pending_batches:
            part = pending_batches.pop()
            raw = orjson.dumps(part)
            if len(raw) > MAX_PACKET_BYTES:
                if len(part) == 1:
                    raise ValueError("pricing projection record exceeds its packet byte bound")
                midpoint = len(part) // 2
                pending_batches.extend((part[midpoint:], part[:midpoint]))
                continue
            yield len(part), len(raw), zlib.compress(raw, 1)


def _profile_records(profiles):
    """Keep each rate segment within its encoded byte limit and retain the whole profile length."""
    for key, rates in sorted(profiles.items()):
        # Decimal strings and positive integer counts contain no JSON escapes.
        overhead = len(orjson.dumps([[key, len(rates), []]]))
        chunk_rates = []
        size = overhead
        start = 0
        for rate, count in rates:
            value = str(rate)
            atom_bytes = len(value) + len(str(count)) + 6
            if chunk_rates and size + atom_bytes > MAX_PACKET_BYTES:
                yield (
                    ("profile_tail", (key, start, chunk_rates))
                    if start
                    else ("profile", (key, len(rates), chunk_rates))
                )
                start += len(chunk_rates)
                chunk_rates = []
                size = overhead
            chunk_rates.append((value, count))
            size += atom_bytes
        yield ("profile_tail", (key, start, chunk_rates)) if start else ("profile", (key, chunk_rates))


def code_packets(binding_ordinal, identity, facts):
    """Encode each kind separately so aggregate reads can skip occurrence payloads."""
    header_rows = [(facts.source_occurrences, len(facts.rates_by_set), len(facts.occurrences))]
    profiles = groupby(_profile_records(facts.rates_by_set), key=itemgetter(0))
    occurrences = ([row[field] for field in _OCCURRENCE_FIELDS] for row in facts.occurrences)

    def groups():
        """Keep profile continuations in order while grouping adjacent records of the same kind."""
        yield "header", header_rows
        for kind, group in profiles:
            yield kind, map(itemgetter(1), group)
        yield "occurrence", occurrences

    next_by_kind = {}
    for kind, records in groups():
        for count, raw_size, packed in _encoded_pages(records):
            ordinal = next_by_kind.get(kind, 0)
            next_by_kind[kind] = ordinal + 1
            yield (*identity, binding_ordinal, kind, ordinal, count, raw_size, sha256(packed).digest(), packed)


def _decode(payload, digest, raw_size, record_count, kind=None):
    is_binary = kind in {"dense_profile", "dense_rows"}
    if (
        not 0 < raw_size <= MAX_PACKET_BYTES
        or not 0 < record_count <= (8192 if is_binary else MAX_PACKET_RECORDS)
        or len(payload) > MAX_PACKET_BYTES + 1024
    ):
        raise PlanPricingProjectionUnavailable("invalid pricing factor packet size")
    if sha256(payload).digest() != digest:
        raise PlanPricingProjectionUnavailable("pricing factor packet checksum differs")
    try:
        decoder = zlib.decompressobj()
        raw = decoder.decompress(payload, raw_size + 1)
        if len(raw) != raw_size or not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
            raise ValueError("invalid length")
        if is_binary:
            width = 5 if kind == "dense_rows" else 1
            if raw_size != record_count * width * 4:
                raise ValueError("invalid dense record length")
            values = np.frombuffer(raw, dtype="<u4")
            return values.reshape(-1, 5) if width == 5 else values
        records = orjson.loads(raw)
        if not isinstance(records, list) or len(records) != record_count:
            raise ValueError("invalid records")
    except (zlib.error, ValueError) as error:
        raise PlanPricingProjectionUnavailable("invalid pricing factor packet") from error
    return records


@dataclass
class FactorReadBudget:
    """Share decoded byte and rate atom limits across every binding in one read."""

    remaining_bytes: int
    remaining_atoms: int = MAX_CODE_RATE_PROFILE_WORK_ROWS

    def consume(self, size, atoms=0):
        """Reserve the work before fetching, expanding or retaining a result."""
        if not 0 <= size <= self.remaining_bytes or not 0 <= atoms <= self.remaining_atoms:
            raise PlanPricingProjectionUnavailable("pricing factor read exceeds its byte or rate atom bound")
        self.remaining_bytes -= size
        self.remaining_atoms -= atoms


@dataclass
class _BindingPackets:
    ordinal: int
    page: object = None
    occurrence_count: int = 0
    source_copies: int = 0
    header: list | None = None
    profiles: dict = field(default_factory=dict)
    partial_profiles: dict = field(default_factory=dict)
    occurrences: list = field(default_factory=list)
    variants: list = field(default_factory=list)
    dense_rows: list = field(default_factory=list)
    dense_profiles: list = field(default_factory=list)


def _header(records, ordinal):
    if ordinal or len(records) != 1 or not isinstance(records[0], list) or len(records[0]) != 3:
        raise PlanPricingProjectionUnavailable("invalid pricing factor header")
    counts = records[0]
    if any(type(n) is not int or not 0 <= n < 2**63 for n in counts) or max(counts[1:]) > counts[0]:
        raise PlanPricingProjectionUnavailable("invalid pricing factor counts")
    return counts


def _rate_profile(rates):
    if not isinstance(rates, list) or not rates:
        raise PlanPricingProjectionUnavailable("invalid pricing factor rate profile")
    decoded_rates = []
    total = 0
    for value, count in rates:
        try:
            if not isinstance(value, str):
                raise ValueError
            rate = Decimal(value)
        except (ValueError, InvalidOperation) as error:
            raise PlanPricingProjectionUnavailable("invalid pricing factor rate") from error
        if not rate.is_finite() or rate < 0 or (decoded_rates and decoded_rates[-1][0] >= rate):
            raise PlanPricingProjectionUnavailable("invalid pricing factor rate")
        if type(count) is not int or not 0 < count < 2**63 - total:
            raise PlanPricingProjectionUnavailable("invalid pricing factor multiplicity")
        total += count
        decoded_rates.append((rate, count))
    return tuple(decoded_rates)


def _source_fragment(fragment):
    if not isinstance(fragment, str):
        raise PlanPricingProjectionUnavailable("invalid pricing factor source fragment")
    parsed = orjson.loads(fragment)
    if not isinstance(parsed, dict):
        raise PlanPricingProjectionUnavailable("invalid pricing factor source fragment")
    return parsed


def _occurrence(entry, binding, ordinal):
    if not isinstance(entry, list):
        raise PlanPricingProjectionUnavailable("invalid pricing factor occurrence")
    occurrence_by_field = dict(zip(_OCCURRENCE_FIELDS, entry, strict=True))
    for name in ("provider_set_key", "price_key", "source_artifact_key", "provider_count", "occurrence_multiplicity"):
        number = occurrence_by_field[name]
        if type(number) is not int or not (
            int(name in ("provider_count", "occurrence_multiplicity")) <= number < 2**63
        ):
            raise PlanPricingProjectionUnavailable("invalid pricing factor occurrence value")
    for name in ("provider_set_ref", "price_set_ref", "rate_pack_ref"):
        if not isinstance(occurrence_by_field[name], str) or not _REF.fullmatch(occurrence_by_field[name]):
            raise PlanPricingProjectionUnavailable("invalid pricing factor occurrence reference")
    occurrence_by_field.update(
        binding_ordinal=binding,
        occurrence_ordinal=ordinal,
    )
    return occurrence_by_field


def _append_profiles(facts, kind, profile_records, budget):
    for profile_record in profile_records:
        key, *metadata, rates = profile_record
        if type(key) is not int or key < 0 or not isinstance(rates, list) or not rates:
            raise PlanPricingProjectionUnavailable("invalid pricing factor rate profile")
        budget.consume(0, len(rates))
        if kind == "profile":
            if key in facts.profiles or key in facts.partial_profiles:
                raise PlanPricingProjectionUnavailable("duplicate pricing factor rate profile")
            if not metadata:
                facts.profiles[key] = _rate_profile(rates)
                continue
            if (
                len(metadata) != 1
                or type(metadata[0]) is not int
                or not 0 < metadata[0] - len(rates) <= budget.remaining_atoms
            ):
                raise PlanPricingProjectionUnavailable("invalid pricing factor profile length")
            facts.partial_profiles[key] = (metadata[0], rates)
        else:
            total, pending = facts.partial_profiles[key]
            if (
                len(metadata) != 1
                or type(metadata[0]) is not int
                or metadata[0] != len(pending)
                or len(pending) + len(rates) > total
            ):
                raise PlanPricingProjectionUnavailable("invalid pricing factor profile continuation")
            pending.extend(rates)
            if len(pending) == total:
                facts.profiles[key] = _rate_profile(pending)
                del facts.partial_profiles[key]


def _append_packet(facts, kind, packet_records, ordinal, budget):
    if kind == "header":
        facts.header = _header(packet_records, ordinal)
        return
    if kind in {"profile", "profile_tail"}:
        _append_profiles(facts, kind, packet_records, budget)
        return
    if kind in {"dense_rows", "dense_profile"}:
        dense_packets = facts.dense_rows if kind == "dense_rows" else facts.dense_profiles
        dense_packets.append(packet_records)
        return
    if kind == "variant":
        for code, fragment in packet_records:
            if type(code) is not int or not 0 <= code < 2**32:
                raise PlanPricingProjectionUnavailable("invalid pricing factor source variant")
            facts.variants.append((code, fragment, _source_fragment(fragment)))
        return
    if kind == "occurrence":
        for entry in packet_records:
            occurrence = _occurrence(entry, facts.ordinal, facts.occurrence_count)
            facts.occurrence_count += 1
            copies = occurrence["occurrence_multiplicity"]
            facts.source_copies += copies
            if facts.page is not None and not facts.page.admit(facts.ordinal, occurrence["provider_set_key"], copies):
                continue
            occurrence["group_fragment"] = _source_fragment(occurrence["group_fragment"])
            budget.consume(len(orjson.dumps(occurrence)))
            facts.occurrences.append(occurrence)
        return
    raise PlanPricingProjectionUnavailable("unknown pricing factor packet kind")


async def _load_packets(session, schema, identity, authorized_ordinals, kinds, budget, page):
    query = text(f'''SELECT binding_ordinal, kind, pack_ordinal, record_count, raw_byte_count, payload_digest, payload
        FROM "{schema}".plan_pricing_factor_code_pack
        WHERE code_system=:system AND code=:code AND binding_ordinal=ANY(CAST(:ordinals AS integer[]))
          AND kind=ANY(CAST(:kinds AS text[])) ORDER BY binding_ordinal,kind,pack_ordinal''').execution_options(
        yield_per=1
    )
    stream = await session.stream(
        query, {"system": identity[0], "code": identity[1], "ordinals": sorted(authorized_ordinals), "kinds": kinds}
    )
    facts_by_binding = {}
    next_by_kind = {}
    try:
        async for binding, kind, ordinal, count, size, digest, compressed_packet in stream:
            budget.consume(size)
            if (
                binding not in authorized_ordinals
                or kind not in kinds
                or ordinal != next_by_kind.get((binding, kind), 0)
            ):
                raise PlanPricingProjectionUnavailable("pricing factor packet coverage differs")
            next_by_kind[binding, kind] = ordinal + 1
            if binding not in facts_by_binding:
                facts_by_binding[binding] = _BindingPackets(binding, page=page)
            try:
                _append_packet(
                    facts_by_binding[binding],
                    kind,
                    _decode(compressed_packet, digest, size, count, kind),
                    ordinal,
                    budget,
                )
            except (TypeError, KeyError, ValueError) as error:
                raise PlanPricingProjectionUnavailable("invalid pricing factor packet records") from error
    finally:
        await stream.close()
    return facts_by_binding


async def read_code_facts(
    session,
    projection_id,
    code_identity,
    binding_ordinals,
    *,
    include_occurrences=True,
    include_profiles=True,
    page=None,
):
    """Read only the caller's authorized bindings in a repeatable, bounded stream."""
    from api.plan_pricing_projection_dense_read import decode_dense

    schema = factor_schema(projection_id)
    if page is not None and (include_profiles or not include_occurrences):
        raise ValueError("a pricing state scan page selects occurrences only")
    authorized_ordinals = set(binding_ordinals)
    if not authorized_ordinals:
        return {}
    kinds = ["header", "dense_rows", "dense_profile"]
    if include_profiles:
        kinds.extend(("profile", "profile_tail"))
    if include_occurrences:
        kinds.extend(("occurrence", "variant"))
    budget = FactorReadBudget(MAX_READ_BYTES)
    selected = await _load_packets(session, schema, code_identity, authorized_ordinals, kinds, budget, page)
    facts_by_ordinal = {}
    for ordinal, facts in selected.items():
        if facts.partial_profiles:
            raise PlanPricingProjectionUnavailable("pricing factor profile coverage is incomplete")
        if facts.header is None:
            raise PlanPricingProjectionUnavailable("pricing factor code header is missing")
        if facts.dense_rows or facts.dense_profiles or facts.variants:
            resolved = await decode_dense(
                session,
                schema,
                facts,
                budget,
                include_profiles=include_profiles,
                include_occurrences=include_occurrences,
            )
        else:
            if (include_profiles and facts.header[1] != len(facts.profiles)) or (
                include_occurrences and facts.header[2] != facts.occurrence_count
            ):
                raise PlanPricingProjectionUnavailable("pricing factor code coverage is incomplete")
            if facts.source_copies > facts.header[0]:
                raise PlanPricingProjectionUnavailable("pricing factor occurrence count differs")
            resolved = FactorCodePrices(facts.header[0], facts.profiles, tuple(facts.occurrences))
        facts_by_ordinal[ordinal] = resolved
    return facts_by_ordinal


async def read_code_rates(session, projection_id, code_identity, binding_ordinals):
    """Read exact effective rates without deserializing source occurrence packets."""
    facts = await read_code_facts(session, projection_id, code_identity, binding_ordinals, include_occurrences=False)
    return {ordinal: record.rates_by_set for ordinal, record in facts.items()}
