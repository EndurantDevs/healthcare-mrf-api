# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Constants, data contracts, batch sizing, and progress tracking for shared snapshot publication."""

from __future__ import annotations

import asyncio
import re
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.ptg_parts.ptg2_shared_price import (
    PreparedSharedPriceArtifacts,
    PreparedSharedPriceKeyMap,
)
from process.ptg_parts.ptg2_shared_publish import SharedBlockCopyMetrics
from process.ptg_parts.ptg2_shared_reuse import SharedPhysicalArtifactIdentity
from process.ptg_parts.ptg2_v4_finalizer_map_sidecars import PackedMapNativeReceipt
from process.ptg_parts.ptg2_v4_snapshot_maps import V4SnapshotMapSummary
from process.ptg_pipeline.publish.compat import publish_override

_REQUIRED_OBJECT_KINDS = frozenset(
    {
        "by_code_provider_shard_v1",
        "by_code_price_page_v4",
        "by_code_price_dictionary",
        "provider_set_count_dictionary",
        "provider_set_codes_v3",
        "provider_set_page_v3_s2",
        "price_set_atom_memberships_v3",
        "price_atoms_v3",
        "graph_npi_groups_v1",
        "graph_group_npis_v1",
        "graph_group_provider_sets_v1",
        "graph_provider_set_groups_v1",
    }
)
_REQUIRED_PRICE_OBJECT_KINDS = _REQUIRED_OBJECT_KINDS - {
    "graph_npi_groups_v1",
    "graph_group_npis_v1",
    "graph_group_provider_sets_v1",
    "graph_provider_set_groups_v1",
}
_V4_DICTIONARY_PUBLICATION_BATCH_CONTRACT = "ptg2_v4_dictionary_publication_adaptive_v1"
_V4_DICTIONARY_DEFAULT_RANGE_ROWS = 100_000
_V4_DICTIONARY_FALLBACK_RANGE_ROWS = 10_000
_V4_DICTIONARY_MAX_ESTIMATED_ROW_WORK_BYTES = 16 * 1024 * 1024
_V4_DICTIONARY_FIXED_WORK_OVERHEAD_BYTES = 64 * 1024
_V4_DICTIONARY_ESTIMATED_ROW_BYTES = 160
_V4_DICTIONARY_SLOW_STATEMENT_SECONDS = 4.0
_V4_DICTIONARY_RECOVERY_STATEMENT_SECONDS = 2.0
_V4_DICTIONARY_HEARTBEAT_SECONDS = 4.0
_V4_TAX_IDENTITY_MANIFEST_CONTRACT = "ptg2_provider_group_tax_identity_v1"
_V4_TAX_IDENTITY_PROJECTION_CONTRACT = "ptg2_provider_tax_identity_projection_v1"
_V4_TAX_NORMALIZATION_CONTRACT = "ein_ascii_digits_or_2_7_hyphen_v1"
_V4_TAX_HMAC_CONTRACT = "hmac_sha256_ptg_tin_v1"
_V4_TAX_CANDIDATE_PREFIX_CONTRACT = "tin_id_128=first_16_bytes(tin_hmac_sha256)"
_V4_TAX_AUTHORITY_CONTRACT = "tin_hmac_sha256_full_32_bytes_authoritative"
_V4_TAX_SOURCE_ORDINAL_CONTRACT = "snapshot_shard_id_sorted_lsb0_bitmap_v1"
_V4_TAX_POLICY_DESCRIPTOR_DOMAIN = b"PTG2V4TINPOLICY\x01"
_V4_TAX_SOURCE_ORDINAL_DOMAIN = b"PTG2V4TAXORD\x01"
_V4_TAX_CONTENT_DOMAIN = b"PTG2V4TAXCONTENT\x01"
_V4_TAX_POLICY_ID = re.compile(r"ptg-tin-hmac-sha256-v1:[a-z0-9](?:[a-z0-9._-]{0,31})\Z")
_V4_TAX_STATE_CODE = {
    "matched_ein": 1,
    "missing": 2,
    "malformed": 3,
    "unsupported_type": 4,
}
_V4_TAX_SUMMARY_FIELDS = frozenset(
    {
        "contract",
        "token_policy_id",
        "token_policy_descriptor_sha256",
        "normalization_contract",
        "hmac_contract",
        "candidate_prefix_contract",
        "authority_contract",
        "source_ordinal_contract",
        "source_ordinal_map",
        "source_ordinal_map_digest",
        "source_shard_count",
        "source_bitmap_bytes",
        "provider_group_count",
        "tax_identity_count",
        "matched_ein_count",
        "missing_count",
        "malformed_count",
        "unsupported_type_count",
        "content_digest",
    }
)
_FINALIZER_STAGE_NAME_DOMAIN = b"PTG2V4FINALIZERSTAGE\x01"


@dataclass(frozen=True)
class SharedSnapshotPublication:
    snapshot_key: int
    serving_index: Mapping[str, Any]
    object_kinds: tuple[str, ...]
    mapping_count: int
    unique_block_count: int
    mapping_digest: bytes
    finalizer_summary: Mapping[str, Any]
    layout_reused_at_seal: bool
    stored_byte_count: int


@dataclass(frozen=True)
class _PreparedFinalizer:
    """Finalizer output produced while independent price stages are still running."""

    summary: Mapping[str, Any]
    price_key_map_export_seconds: float
    finalizer_seconds: float
    overlap_wall_seconds: float


@dataclass(frozen=True)
class _PreparedPricePublication:
    """Price blocks published while the Rust finalizer is still running."""

    publication: Any
    publish_seconds: float


@dataclass(frozen=True)
class _EarlyFinalizerInputs:
    """Inputs consumed once the validated price-key map becomes available."""

    raw_work_directory: str | Path
    serving_run_entries: Iterable[Mapping[str, Any]]
    code_dictionary_entries: Iterable[Mapping[str, Any]]
    provider_set_metadata_entries: Iterable[Mapping[str, Any]]
    expected_source_identities: Iterable[Mapping[str, Any] | SharedPhysicalArtifactIdentity]
    consume_serving_inputs: bool = False


_EarlyFinalizerResult = tuple[
    PreparedSharedPriceArtifacts,
    float,
    _PreparedFinalizer | None,
    _PreparedPricePublication | None,
]
_PreparedPriceKeyFuture = asyncio.Future[PreparedSharedPriceKeyMap]


@dataclass(frozen=True)
class _FinalizerBlockPublicationResult:
    """Keep durable publication and immutable COPY proof together."""

    publication: Any
    serving_copy: SharedBlockCopyMetrics | None = None
    price_dictionary_copy: SharedBlockCopyMetrics | None = None
    native_receipt: PackedMapNativeReceipt | None = None

    def copy_manifest(self) -> dict[str, Any]:
        """Return per-lane and total selective-staging proof."""
        if self.native_receipt is not None:
            if self.serving_copy is not None or self.price_dictionary_copy is not None:
                raise RuntimeError("finalizer block publication mixed COPY contracts")
            return self.native_receipt.manifest()
        if self.serving_copy is None or self.price_dictionary_copy is None:
            raise RuntimeError("finalizer block publication omitted COPY proof")
        total = SharedBlockCopyMetrics.combine(self.serving_copy, self.price_dictionary_copy)
        return {
            "contract": "selective_shared_block_copy_v1",
            "serving": self.serving_copy.as_dict(),
            "price_dictionary": self.price_dictionary_copy.as_dict(),
            "total": total.as_dict(),
        }


@dataclass(frozen=True)
class _FinalizerBlockStageRequest:
    schema_name: str
    stage_table: str
    snapshot_key: int
    build_token: str
    expected_generation: str
    finalizer_summary: Mapping[str, Any]
    serving_summary: Mapping[str, Any]
    price_summary: Mapping[str, Any]
    work_directory: Path
    packed: bool
    progress_callback: Callable[[str, int], None] | None


@dataclass(frozen=True)
class _V4DenseDictionaryStage:
    """One V4 stage with bounded validation and publication metadata."""

    stage_table: str
    key_name: str
    expected_count: int
    target_table: str
    columns: tuple[str, ...]
    value_predicate: str
    sum_expression: str = "0"
    expected_sum: int | None = None
    dense_keys: bool = True
    estimated_row_bytes: int = _V4_DICTIONARY_ESTIMATED_ROW_BYTES


@dataclass(frozen=True)
class _V4DictionaryPublicationBatchContract:
    """Authenticated runtime contract for bounded V4 dictionary row work."""

    contract: str = _V4_DICTIONARY_PUBLICATION_BATCH_CONTRACT
    default_range_rows: int = _V4_DICTIONARY_DEFAULT_RANGE_ROWS
    fallback_range_rows: int = _V4_DICTIONARY_FALLBACK_RANGE_ROWS
    max_estimated_row_work_bytes: int = _V4_DICTIONARY_MAX_ESTIMATED_ROW_WORK_BYTES
    fixed_work_overhead_bytes: int = _V4_DICTIONARY_FIXED_WORK_OVERHEAD_BYTES
    estimated_row_bytes: int = _V4_DICTIONARY_ESTIMATED_ROW_BYTES
    slow_statement_millis: int = int(_V4_DICTIONARY_SLOW_STATEMENT_SECONDS * 1_000)
    recovery_statement_millis: int = int(_V4_DICTIONARY_RECOVERY_STATEMENT_SECONDS * 1_000)
    heartbeat_millis: int = int(_V4_DICTIONARY_HEARTBEAT_SECONDS * 1_000)

    def as_dict(self) -> dict[str, int | str]:
        """Return the exact manifest-safe publication policy."""
        return {
            "contract": self.contract,
            "default_range_rows": self.default_range_rows,
            "fallback_range_rows": self.fallback_range_rows,
            "max_estimated_row_work_bytes": self.max_estimated_row_work_bytes,
            "fixed_work_overhead_bytes": self.fixed_work_overhead_bytes,
            "estimated_row_bytes": self.estimated_row_bytes,
            "slow_statement_millis": self.slow_statement_millis,
            "recovery_statement_millis": self.recovery_statement_millis,
            "heartbeat_millis": self.heartbeat_millis,
        }


_V4_DICTIONARY_BATCH_CONTRACT = _V4DictionaryPublicationBatchContract()


class _V4DictionaryBatchSizer:
    """Adapt row ranges without weakening the estimated row-work ceiling."""

    def __init__(self, *, estimated_row_bytes: int) -> None:
        normalized_row_bytes = int(estimated_row_bytes)
        if normalized_row_bytes <= 0:
            raise ValueError("PTG V4 dictionary row estimate must be positive")
        max_work_bytes = publish_override(
            "_V4_DICTIONARY_MAX_ESTIMATED_ROW_WORK_BYTES",
            _V4_DICTIONARY_MAX_ESTIMATED_ROW_WORK_BYTES,
        )
        fixed_overhead = publish_override(
            "_V4_DICTIONARY_FIXED_WORK_OVERHEAD_BYTES",
            _V4_DICTIONARY_FIXED_WORK_OVERHEAD_BYTES,
        )
        default_range_rows = publish_override(
            "_V4_DICTIONARY_DEFAULT_RANGE_ROWS",
            _V4_DICTIONARY_DEFAULT_RANGE_ROWS,
        )
        fallback_range_rows = publish_override(
            "_V4_DICTIONARY_FALLBACK_RANGE_ROWS",
            _V4_DICTIONARY_FALLBACK_RANGE_ROWS,
        )
        payload_budget = max_work_bytes - fixed_overhead
        if payload_budget <= 0:
            raise RuntimeError("PTG V4 dictionary row-work budget is invalid")
        byte_limited_rows = max(1, payload_budget // normalized_row_bytes)
        self.maximum_rows = min(default_range_rows, byte_limited_rows)
        self.fallback_rows = min(fallback_range_rows, self.maximum_rows)
        self.current_rows = self.maximum_rows

    def observe(self, elapsed_seconds: float) -> None:
        """Shrink slow ranges and recover fast ranges geometrically."""
        slow_seconds = publish_override(
            "_V4_DICTIONARY_SLOW_STATEMENT_SECONDS",
            _V4_DICTIONARY_SLOW_STATEMENT_SECONDS,
        )
        recovery_seconds = publish_override(
            "_V4_DICTIONARY_RECOVERY_STATEMENT_SECONDS",
            _V4_DICTIONARY_RECOVERY_STATEMENT_SECONDS,
        )
        normalized_elapsed = max(float(elapsed_seconds), 0.0)
        if normalized_elapsed >= slow_seconds:
            self.current_rows = max(self.fallback_rows, self.current_rows // 2)
        elif normalized_elapsed <= recovery_seconds and self.current_rows < self.maximum_rows:
            self.current_rows = min(self.maximum_rows, self.current_rows * 2)


@dataclass(frozen=True)
class _V4TaxIdentityContract:
    """Independently authenticated tax-identity publication contract."""

    token_policy_id: str
    token_policy_descriptor_sha256: bytes
    source_ordinal_map: tuple[Mapping[str, Any], ...]
    source_ordinal_map_digest: bytes
    source_shard_count: int
    source_bitmap_bytes: int
    provider_group_count: int
    tax_identity_count: int
    matched_ein_count: int
    missing_count: int
    malformed_count: int
    unsupported_type_count: int
    content_digest: bytes


@dataclass(frozen=True)
class _V4TaxIdentityPublication:
    """Exact manifest and relational storage accounted beneath one V4 root."""

    manifest: Mapping[str, Any]
    provider_group_count: int
    tax_identity_count: int
    artifact_byte_count: int


class _MeasuredPublicationProgress:
    """Coalesce exact lane counters into live movement at most every four seconds."""

    def __init__(
        self,
        stage: str,
        callback: Callable[[str, Mapping[str, int]], None] | None,
        *,
        interval_seconds: float = 4.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.stage = stage
        self._callback = callback
        self._interval_seconds = max(float(interval_seconds), 0.01)
        self._clock = clock
        self._totals: dict[str, int] = {}
        self._last_emitted: dict[str, int] = {}
        self._next_emit_at = self._clock() + self._interval_seconds

    def add(self, metric: str, amount: int) -> None:
        """Record one exact positive work delta and emit on the cadence."""
        normalized_amount = int(amount)
        if normalized_amount <= 0:
            return
        metric_name = str(metric or "").strip()
        if not metric_name:
            raise ValueError("publication progress metric must be non-empty")
        self._totals[metric_name] = self._totals.get(metric_name, 0) + normalized_amount
        now = self._clock()
        if now >= self._next_emit_at:
            self.flush(now=now)

    def flush(self, *, now: float | None = None) -> None:
        """Publish changed exact counters, including the final partial interval."""
        if self._callback is None or self._totals == self._last_emitted:
            return
        observed_at = self._clock() if now is None else float(now)
        self._callback(self.stage, dict(self._totals))
        self._last_emitted = dict(self._totals)
        self._next_emit_at = observed_at + self._interval_seconds

    def heartbeat(self) -> None:
        """Re-emit only completed counters while one bounded query is active."""
        if self._callback is None or not self._totals:
            return
        observed_at = self._clock()
        if observed_at < self._next_emit_at:
            return
        self._callback(self.stage, dict(self._totals))
        self._last_emitted = dict(self._totals)
        self._next_emit_at = observed_at + self._interval_seconds


def _progress_callback_kwargs(
    progress_callback: Callable[..., None] | None,
) -> dict[str, Any]:
    """Return an optional progress keyword without perturbing the V3 call shape."""
    return {"progress_callback": progress_callback} if progress_callback is not None else {}


@dataclass(frozen=True)
class _V4GraphPublication:
    """Published V4 graph CAS, packed maps, and relational dictionaries."""

    object_kinds: tuple[str, ...]
    mapping_count: int
    unique_block_count: int
    block_count: int
    owner_count: int
    provider_group_count: int
    npi_count: int
    support_digest: bytes
    logical_byte_count: int
    stored_byte_count: int
    map_summary: V4SnapshotMapSummary
    representation: str
    adaptive_layout: Mapping[str, Any]
    compiler_summary: Mapping[str, Any]
    dictionary_publication: Mapping[str, Any]
    inferred_taxonomy_candidates: Mapping[str, Any]
    provider_tax_identity: Mapping[str, Any]
    provider_tax_identity_source: Mapping[str, Any]
    audit_witness_path: Path


@dataclass(frozen=True)
class _V4AtomicPublishContext:
    """Immutable database coordinates for one atomic V4 publication."""

    schema_name: str
    block_stage: str
    logical_snapshot_id: str
    snapshot_key: int
    build_token: str


@dataclass(frozen=True)
class _V4GraphCoordinates:
    """Immutable layout coordinates used before the graph stage exists."""

    schema_name: str
    logical_snapshot_id: str
    snapshot_key: int
    build_token: str


@dataclass(frozen=True)
class _V4ReferenceContract:
    """Authenticated compiler-file measurements checked after streaming."""

    byte_count: int
    sha256: str
    row_count: int


@dataclass(frozen=True)
class _V4CompilerCopySpec:
    schema_name: str
    stage_table: str
    columns: tuple[str, ...]
    expected_byte_count: int
    expected_sha256: str
    label: str


class _V4MeasuredCopyReader:
    """Report exact bytes handed to PostgreSQL from one authenticated file."""

    def __init__(
        self,
        source: Any,
        progress_callback: Callable[[str, int], None] | None,
    ) -> None:
        self._source = source
        self._progress_callback = progress_callback

    def read(self, size: int = -1) -> bytes:
        """Read and report bytes from the already-authenticated descriptor."""
        chunk = self._source.read(size)
        if chunk and self._progress_callback is not None:
            self._progress_callback("copy_bytes", len(chunk))
        return chunk
