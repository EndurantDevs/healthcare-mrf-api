# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Encode sorted provider factor keys in a bounded, independently readable packet."""

import zlib
from struct import Struct

import numpy as np

from api.plan_pricing_projection_factors import FACTOR_BATCH_EDGES

_COUNT = Struct("<I")
_MAX_KEY = 2**32 - 1


def pack_provider_factors(factors):
    """Prefix little-endian uint32 deltas with the original element count."""
    count = len(factors)
    if not 1 <= count <= FACTOR_BATCH_EDGES:
        raise ValueError("provider factor count is out of range")
    keys = np.asarray(factors)
    if (
        keys.ndim != 1
        or keys.dtype.kind not in "iu"
        or keys[0] < 0
        or keys[-1] > _MAX_KEY
        or np.any(keys[1:] <= keys[:-1])
    ):
        raise ValueError("provider factors must be strictly increasing unsigned 32-bit keys")
    deltas = np.empty(count, dtype="<u4")
    deltas[0] = keys[0]
    np.subtract(keys[1:], keys[:-1], out=deltas[1:], casting="unsafe")
    return _COUNT.pack(count) + zlib.compress(deltas, level=1)


def unpack_provider_factors(payload, expected_count=None):
    """Decode a complete packet and reject count, ordering and key-domain violations."""
    if not isinstance(payload, bytes) or len(payload) < _COUNT.size:
        raise ValueError("invalid provider factor packet")
    count = _COUNT.unpack_from(payload)[0]
    if not 1 <= count <= FACTOR_BATCH_EDGES or (
        expected_count is not None and (type(expected_count) is not int or count != expected_count)
    ):
        raise ValueError("provider factor count differs")
    size = count * 4
    if len(payload) > _COUNT.size + size + 1024:
        raise ValueError("provider factor packet exceeds its size bound")
    stream = zlib.decompressobj()
    try:
        raw = stream.decompress(memoryview(payload)[_COUNT.size :], size + 1)
    except zlib.error as exc:
        raise ValueError("invalid compressed provider factors") from exc
    if len(raw) != size or not stream.eof or stream.unused_data or stream.unconsumed_tail:
        raise ValueError("incomplete or oversized provider factor packet")
    deltas = np.frombuffer(raw, dtype="<u4")
    if np.any(deltas[1:] == 0) or int(deltas.sum(dtype=np.uint64)) > _MAX_KEY:
        raise ValueError("provider factor keys are out of order or out of range")
    return np.cumsum(deltas, dtype=np.uint32)
