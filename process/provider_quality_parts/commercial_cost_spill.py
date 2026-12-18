# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Sharded binary spill and per-bucket grouping for bounded-RAM commercial provider COPY."""

from __future__ import annotations

import contextlib
import os
import re
import tempfile
from collections import defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np

from process.provider_quality_parts.commercial_cost_scoring import (
    INST_MAX_CENTS,
    INST_MIN_CENTS,
    PROF_MAX_CENTS,
    PROF_MIN_CENTS,
)

SPILL_BUCKET_COUNT = 64
SPILL_WRITE_BUFFER_BYTES = 65_536
_MAX_VALID_NPI = np.uint64((1 << 34) - 1)
SPILL_RECORD_DTYPE = np.dtype(
    [
        ("npi", "<u8"),
        ("bclass", "<u1"),
        ("code_index", "<i2"),
        ("rate_cents", "<u4"),
    ],
    align=False,
)
BCLASS_TO_SPILL_CODE = {"professional": 0, "institutional": 1}
SPILL_CODE_TO_BCLASS = ("professional", "institutional")
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


def _qualified(schema: str, table: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(schema) or not _SAFE_IDENT_RE.fullmatch(table):
        raise ValueError(f"Unsafe SQL identifier: {schema!r}.{table!r}")
    return f'"{schema}"."{table}"'


def _advise_dontneed(file_descriptor: int) -> None:
    advise_fn = getattr(os, "posix_fadvise", None)
    dontneed = getattr(os, "POSIX_FADV_DONTNEED", None)
    if callable(advise_fn) and dontneed is not None:
        with contextlib.suppress(OSError):
            advise_fn(file_descriptor, 0, 0, dontneed)


class ShardedProviderRateSpill:
    """Hash-sharded temporary binary store for (npi, bclass, code_index, rate_cents) tuples."""

    def __init__(self, *, bucket_count: int = SPILL_BUCKET_COUNT) -> None:
        if bucket_count <= 0 or (bucket_count & (bucket_count - 1)) != 0:
            raise ValueError(f"bucket_count must be a positive power of two, got {bucket_count}")
        self._bucket_count = int(bucket_count)
        self._bucket_mask = np.uint64(self._bucket_count - 1)
        self._temp_dir = tempfile.TemporaryDirectory(prefix="plan_cost_spill_")
        self._root = Path(self._temp_dir.name)
        self._handles: dict[int, Any] = {}
        self._expected_counts: list[int] = [0] * self._bucket_count
        self._total_records = 0
        self._writes_finalized = False
        self._cleaned_up = False

    @property
    def bucket_count(self) -> int:
        """Return configured power-of-two bucket count."""
        return self._bucket_count

    @property
    def total_records(self) -> int:
        """Return total raw (npi, bclass, code_index, rate_cents) records spilled."""
        return self._total_records

    def bucket_path(self, bucket_index: int) -> Path:
        """Return filesystem path for one bucket shard."""
        return self._root / f"bucket_{bucket_index:03d}.bin"

    def _writer_for_bucket(self, bucket_index: int) -> Any:
        handle = self._handles.get(bucket_index)
        if handle is None:
            handle = open(self.bucket_path(bucket_index), "wb", buffering=SPILL_WRITE_BUFFER_BYTES)
            self._handles[bucket_index] = handle
        return handle

    def append_code_arrays(
        self,
        *,
        code_index: int,
        billing_class: str,
        npis: np.ndarray,
        rate_cents: np.ndarray,
    ) -> None:
        """Partition one code stratum's parallel NumPy arrays into hash-sharded bucket files."""
        if self._writes_finalized:
            raise RuntimeError("Cannot append to a finalized ShardedProviderRateSpill")
        if code_index < 0 or code_index > 32_767:
            raise ValueError(f"code_index out of int16 range: {code_index}")
        if npis.shape != rate_cents.shape or npis.ndim != 1:
            raise ValueError("npis and rate_cents must be 1D arrays of equal length")
        record_count = int(npis.size)
        if record_count == 0:
            return
        bclass_code = BCLASS_TO_SPILL_CODE[billing_class]
        npi_u64 = np.asarray(npis, dtype=np.uint64)
        rate_u32 = np.asarray(rate_cents, dtype=np.uint32)
        spill_rows = np.empty(record_count, dtype=SPILL_RECORD_DTYPE)
        spill_rows["npi"] = npi_u64
        spill_rows["bclass"] = np.uint8(bclass_code)
        spill_rows["code_index"] = np.int16(code_index)
        spill_rows["rate_cents"] = rate_u32

        buckets = npi_u64 & self._bucket_mask
        order = np.argsort(buckets, kind="stable")
        sorted_buckets = buckets[order]
        sorted_spill_rows = spill_rows[order]
        unique_buckets, starts, counts = np.unique(sorted_buckets, return_index=True, return_counts=True)
        for bucket_val, start_val, count_val in zip(
            unique_buckets.tolist(), starts.tolist(), counts.tolist(), strict=True
        ):
            chunk = sorted_spill_rows[start_val : start_val + count_val]
            handle = self._writer_for_bucket(bucket_val)
            handle.write(chunk.tobytes())
            self._expected_counts[bucket_val] += count_val
        self._total_records += record_count

    def finalize_writes(self) -> None:
        """Flush and close all open bucket writers so files are ready for bucket-by-bucket reads."""
        if self._writes_finalized:
            return
        for handle in self._handles.values():
            handle.flush()
            _advise_dontneed(handle.fileno())
            handle.close()
        self._handles.clear()
        self._writes_finalized = True

    def iter_buckets(self) -> Iterator[tuple[int, np.ndarray]]:
        """Yield (bucket_index, records) sequentially, validating exact byte/record counts and unlinking."""
        self.finalize_writes()
        item_size = int(SPILL_RECORD_DTYPE.itemsize)
        for bucket_index in range(self._bucket_count):
            expected_count = self._expected_counts[bucket_index]
            if expected_count == 0:
                continue
            path = self.bucket_path(bucket_index)
            expected_bytes = expected_count * item_size
            actual_bytes = path.stat().st_size
            if actual_bytes != expected_bytes:
                raise RuntimeError(
                    f"Spill bucket {bucket_index} byte size mismatch: expected {expected_bytes}, got {actual_bytes}"
                )
            with open(path, "rb") as read_handle:
                records = np.fromfile(read_handle, dtype=SPILL_RECORD_DTYPE)
                _advise_dontneed(read_handle.fileno())
            if int(records.size) != expected_count:
                raise RuntimeError(
                    f"Spill bucket {bucket_index} record count mismatch: expected {expected_count}, got {records.size}"
                )
            path.unlink()
            yield bucket_index, records

    def cleanup(self) -> None:
        """Close any remaining handles and remove the temporary spill directory idempotently."""
        if self._cleaned_up:
            return
        for handle in list(self._handles.values()):
            with contextlib.suppress(OSError):
                handle.close()
        self._handles.clear()
        self._temp_dir.cleanup()
        self._cleaned_up = True


def _validate_decoded_bucket_rows(bucket_rows: np.ndarray) -> None:
    """Reject corrupt NPI, billing-class, code-index, or out-of-bounds rate values fail-closed."""
    npi_col = bucket_rows["npi"]
    bclass_col = bucket_rows["bclass"]
    code_col = bucket_rows["code_index"]
    rate_col = bucket_rows["rate_cents"]
    if bool(np.any((npi_col == 0) | (npi_col > _MAX_VALID_NPI))):
        raise RuntimeError("Spill bucket contains nonpositive or out-of-range NPI")
    if bool(np.any(bclass_col > 1)):
        raise RuntimeError("Spill bucket contains unknown billing class code")
    if bool(np.any(code_col < 0)):
        raise RuntimeError("Spill bucket contains negative code_index")
    if bool(np.any((bclass_col == 0) & ((rate_col < PROF_MIN_CENTS) | (rate_col > PROF_MAX_CENTS)))):
        raise RuntimeError("Spill bucket contains professional rate_cents outside bounds")
    if bool(np.any((bclass_col == 1) & ((rate_col < INST_MIN_CENTS) | (rate_col > INST_MAX_CENTS)))):
        raise RuntimeError("Spill bucket contains institutional rate_cents outside bounds")


def group_bucket_records(
    bucket_rows: np.ndarray,
) -> tuple[list[int], dict[int, list[str]], dict[tuple[int, str], tuple[list[int], list[int]]]]:
    """Sort one bucket by (npi, bclass, code_index), validate values and ascending codes, and return Python ints."""
    if bucket_rows.size == 0:
        return [], {}, {}
    _validate_decoded_bucket_rows(bucket_rows)
    order = np.lexsort((bucket_rows["code_index"], bucket_rows["bclass"], bucket_rows["npi"]))
    sorted_rec = bucket_rows[order]
    npi_col = sorted_rec["npi"]
    bclass_col = sorted_rec["bclass"]
    code_col = sorted_rec["code_index"]
    rate_col = sorted_rec["rate_cents"]

    same_pair = (npi_col[1:] == npi_col[:-1]) & (bclass_col[1:] == bclass_col[:-1])
    if bool(np.any(same_pair & (code_col[1:] <= code_col[:-1]))):
        raise RuntimeError("Spill bucket contains duplicate or non-ascending code_index for a (npi, bclass) pair")

    change_points = np.flatnonzero(~same_pair) + 1
    starts = np.concatenate((np.array([0], dtype=np.int64), change_points))
    ends = np.concatenate((change_points, np.array([int(sorted_rec.size)], dtype=np.int64)))

    classes_by_npi: dict[int, list[str]] = defaultdict(list)
    rates_by_key: dict[tuple[int, str], tuple[list[int], list[int]]] = {}
    for start_idx, end_idx in zip(starts.tolist(), ends.tolist(), strict=True):
        npi_val = int(npi_col[start_idx])
        bclass_name = SPILL_CODE_TO_BCLASS[int(bclass_col[start_idx])]
        classes_by_npi[npi_val].append(bclass_name)
        rates_by_key[(npi_val, bclass_name)] = (
            code_col[start_idx:end_idx].tolist(),
            rate_col[start_idx:end_idx].tolist(),
        )
    ordered_npis = sorted(classes_by_npi)
    for bclasses in classes_by_npi.values():
        bclasses.sort()
    return ordered_npis, dict(classes_by_npi), rates_by_key


def _claims_revision_table(schema: str) -> str | None:
    from db.procedure_taxonomy_signal_sql import (
        TAXONOMY_PUBLICATION_STATE,
        procedure_taxonomy_control_schema,
        procedure_taxonomy_publication_schema,
    )

    pub_schema = procedure_taxonomy_publication_schema()
    if pub_schema is None or schema != (os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"):
        return None
    return _qualified(procedure_taxonomy_control_schema(pub_schema), TAXONOMY_PUBLICATION_STATE)


def _format_quality_part(quality_row: Any) -> tuple[Any, Any] | None:
    return None if quality_row is None else (quality_row["lineage_id"], quality_row["local_generation"])


def _format_claims_fallback_part(claims_row: Any) -> tuple[Any, Any, Any] | None:
    return (
        None if claims_row is None else (claims_row["row_count"], claims_row["max_updated_at"], claims_row["prov_sum"])
    )


async def read_quality_metadata_token(
    driver: Any,
    *,
    schema: str,
    anchor_year: int,
) -> tuple[Any, ...] | None:
    """Read swap-atomic provider-quality and claims-pricing logical revision tokens on an asyncpg driver."""
    fetchrow_fn = getattr(driver, "fetchrow", None)
    if not callable(fetchrow_fn):
        return None
    quality_row = await fetchrow_fn(
        f"""
        SELECT local_lineage_id::text AS lineage_id, local_generation
        FROM {_qualified(schema, "reference_family_result_generation")}
        WHERE importer_id = 'provider-quality'
        LIMIT 1
        """
    )
    quality_part = _format_quality_part(quality_row)
    claims_rev_table = _claims_revision_table(schema)
    if claims_rev_table is not None:
        rev_row = await fetchrow_fn(f"SELECT input_revision FROM {claims_rev_table} WHERE singleton")
        claims_part: Any = None if rev_row is None else ("input_revision", int(rev_row["input_revision"]))
        return (quality_part, claims_part)
    claims_row = await fetchrow_fn(
        f"""
        SELECT COUNT(*) AS row_count,
               MAX(updated_at) AS max_updated_at,
               SUM(COALESCE(provider_count, 0)) AS prov_sum
        FROM {_qualified(schema, "pricing_procedure_peer_stats")}
        WHERE year = $1
          AND geography_scope = 'national'
        """,
        int(anchor_year),
    )
    return (quality_part, _format_claims_fallback_part(claims_row))


async def read_quality_metadata_token_on_session(
    session: Any,
    *,
    schema: str,
    anchor_year: int,
) -> tuple[Any, ...] | None:
    """Read swap-atomic provider-quality and claims-pricing logical revision tokens on an SQLAlchemy session."""
    from sqlalchemy import text

    execute_fn = getattr(session, "execute", None)
    if not callable(execute_fn):
        return None
    quality_res = await execute_fn(
        text(
            f"""
            SELECT local_lineage_id::text AS lineage_id, local_generation
            FROM {_qualified(schema, "reference_family_result_generation")}
            WHERE importer_id = 'provider-quality'
            LIMIT 1
            """
        )
    )
    quality_part = _format_quality_part(quality_res.mappings().first())
    claims_rev_table = _claims_revision_table(schema)
    if claims_rev_table is not None:
        rev_res = await execute_fn(text(f"SELECT input_revision FROM {claims_rev_table} WHERE singleton"))
        rev_row = rev_res.mappings().first()
        claims_part: Any = None if rev_row is None else ("input_revision", int(rev_row["input_revision"]))
        return (quality_part, claims_part)
    claims_res = await execute_fn(
        text(
            f"""
            SELECT COUNT(*) AS row_count,
                   MAX(updated_at) AS max_updated_at,
                   SUM(COALESCE(provider_count, 0)) AS prov_sum
            FROM {_qualified(schema, "pricing_procedure_peer_stats")}
            WHERE year = :anchor_year
              AND geography_scope = 'national'
            """
        ),
        {"anchor_year": int(anchor_year)},
    )
    return (quality_part, _format_claims_fallback_part(claims_res.mappings().first()))
