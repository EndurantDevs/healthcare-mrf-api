# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Configuration constants and environment helpers for PTG imports."""

from __future__ import annotations

import contextvars
import os
from collections.abc import Generator, Mapping
from contextlib import contextmanager

TEST_TOC_FILES = 2
TEST_TOC_JOBS = 2
TEST_PROVIDER_GROUPS = 50
TEST_IN_NETWORK_ITEMS = 25
TEST_NEGOTIATED_PRICES = 250
TEST_ALLOWED_ITEMS = 25

PTG2_PROGRESS_INTERVAL_SECONDS_ENV = "HLTHPRT_PTG2_PROGRESS_INTERVAL_SECONDS"
PTG2_COMPACT_IMPORT_ENV = "HLTHPRT_PTG2_COMPACT_IMPORT"
PTG2_COMPACT_BATCH_ROWS_ENV = "HLTHPRT_PTG2_COMPACT_BATCH_ROWS"
PTG2_COMPACT_SERVING_TABLE_ENV = "HLTHPRT_PTG2_COMPACT_SERVING_TABLE"
PTG2_COMPACT_BULK_DROP_INDEXES_ENV = "HLTHPRT_PTG2_COMPACT_BULK_DROP_INDEXES"
PTG2_COMPACT_SERVING_INDEX_MODE_ENV = "HLTHPRT_PTG2_COMPACT_SERVING_INDEX_MODE"
PTG2_COMPACT_DICTIONARY_INDEX_MODE_ENV = "HLTHPRT_PTG2_COMPACT_DICTIONARY_INDEX_MODE"
PTG2_MANIFEST_DIRECT_COPY_TASKS_ENV = "HLTHPRT_PTG2_MANIFEST_DIRECT_COPY_TASKS"
PTG2_FILE_PROCESS_CONCURRENCY_ENV = "HLTHPRT_PTG2_FILE_PROCESS_CONCURRENCY"
PTG2_SOURCE_IMPORT_LOCK_ENABLED_ENV = "HLTHPRT_PTG2_SOURCE_IMPORT_LOCK_ENABLED"
PTG2_AUTO_ACTIVATE_CANDIDATES_ENV = "HLTHPRT_PTG2_AUTO_ACTIVATE_CANDIDATES"
PTG2_MANIFEST_PROVIDER_NPI_SIDECAR_ENABLED_ENV = "HLTHPRT_PTG2_MANIFEST_PROVIDER_NPI_SIDECAR_ENABLED"
PTG2_RUST_SCANNER_BIN_ENV = "HLTHPRT_PTG2_RUST_SCANNER_BIN"
PTG2_RUST_REQUIRE_RELEASE_ENV = "HLTHPRT_PTG2_RUST_REQUIRE_RELEASE"
PTG2_COMPACT_COPY_TASKS_ENV = "HLTHPRT_PTG2_COMPACT_COPY_TASKS"
PTG2_COMPACT_COPY_KIND_TASKS_ENV = "HLTHPRT_PTG2_COMPACT_COPY_KIND_TASKS"
PTG2_COMPACT_SERVING_COPY_TASKS_ENV = "HLTHPRT_PTG2_COMPACT_SERVING_COPY_TASKS"
PTG2_RUST_WORKERS_ENV = "HLTHPRT_PTG2_RUST_WORKERS"
PTG2_RUST_RAPIDGZIP_THREADS_ENV = "HLTHPRT_PTG2_RUST_RAPIDGZIP_THREADS"
PTG2_RUST_WORK_QUEUE_ENV = "HLTHPRT_PTG2_RUST_WORK_QUEUE"
PTG2_RUST_SPLIT_NEGOTIATED_RATES_ENV = "HLTHPRT_PTG2_RUST_SPLIT_NEGOTIATED_RATES"
PTG2_RUST_PARSE_IN_WORKERS_ENV = "HLTHPRT_PTG2_RUST_PARSE_IN_WORKERS"
PTG2_RUST_TOP_LEVEL_BYTE_SCAN_ENV = "HLTHPRT_PTG2_RUST_TOP_LEVEL_BYTE_SCAN"
PTG2_RUST_EVENT_QUEUE_ENV = "HLTHPRT_PTG2_RUST_EVENT_QUEUE"
PTG2_RUST_PROVIDER_REFS_IN_WORKERS_ENV = "HLTHPRT_PTG2_RUST_PROVIDER_REFS_IN_WORKERS"
PTG2_RUST_PROVIDER_REF_WORKERS_ENV = "HLTHPRT_PTG2_RUST_PROVIDER_REF_WORKERS"
PTG2_RUST_PROVIDER_REF_QUEUE_ENV = "HLTHPRT_PTG2_RUST_PROVIDER_REF_QUEUE"
PTG2_RUST_PROVIDER_REF_CHUNK_ITEMS_ENV = "HLTHPRT_PTG2_RUST_PROVIDER_REF_CHUNK_ITEMS"
PTG2_RUST_RAW_CHUNK_BYTES_ENV = "HLTHPRT_PTG2_RUST_RAW_CHUNK_BYTES"
PTG2_RUST_PROVIDER_REF_RAW_CHUNK_BYTES_ENV = "HLTHPRT_PTG2_RUST_PROVIDER_REF_RAW_CHUNK_BYTES"
PTG2_V3_FINALIZER_WORKERS_ENV = "HLTHPRT_PTG2_V3_FINALIZER_WORKERS"
PTG2_V3_FINALIZER_IDENTITY_MAP_MAX_BYTES_ENV = "HLTHPRT_PTG2_V3_FINALIZER_IDENTITY_MAP_MAX_BYTES"
PTG2_V3_FINALIZER_TOTAL_SORT_MEMORY_BYTES_ENV = "HLTHPRT_PTG2_V3_FINALIZER_TOTAL_SORT_MEMORY_BYTES"
PTG2_V3_FINALIZER_LEGACY_MEMORY_RECORDS_ENV = "HLTHPRT_PTG2_V3_FINALIZER_MEMORY_RECORDS"
PTG2_SNAPSHOT_ARCH_ENV = "HLTHPRT_PTG2_SNAPSHOT_ARCH"
PTG2_PROVIDER_GRAPH_V4_ENV = "HLTHPRT_PTG2_PROVIDER_GRAPH_V4"
PTG2_DEFAULT_PROVIDER_GRAPH_V4 = True

PTG2_SNAPSHOT_ARCH_POSTGRES_BINARY_V3 = "postgres_binary_v3"
PTG2_POSTGRES_BINARY_SNAPSHOT_ARCHES = frozenset({PTG2_SNAPSHOT_ARCH_POSTGRES_BINARY_V3})
PTG2_POSTGRES_BINARY_PROVIDER_MEMBERSHIP_ARCHES = frozenset({PTG2_SNAPSHOT_ARCH_POSTGRES_BINARY_V3})
PTG2_PROVIDER_SCOPE_STRATEGY_MATERIALIZED_RATE_SCOPE = "materialized_rate_scope"
PTG2_PROVIDER_SCOPE_STRATEGY_COMPONENT_TABLE = "component_table"
PTG2_PROVIDER_SCOPE_STRATEGY_SIDECAR = "sidecar_provider_scope"

PTG2_DEFAULT_COMPACT_COPY_TASKS = 4
PTG2_DEFAULT_FAST_JSON_LOADS = True
PTG2_DEFAULT_COMPACT_COPY_KIND_TASKS = 1
PTG2_DEFAULT_COMPACT_SERVING_COPY_TASKS = 1
PTG2_DEFAULT_RUST_WORKERS = 16
PTG2_DEFAULT_RUST_WORK_QUEUE = 32
PTG2_DEFAULT_RUST_EVENT_QUEUE = 128
PTG2_DEFAULT_RUST_SPLIT_NEGOTIATED_RATES = 8192
PTG2_DEFAULT_MANIFEST_DIRECT_COPY_TASKS = 16
PTG2_DEFAULT_DOWNLOAD_TASKS = 4
PTG2_DEFAULT_DOWNLOAD_PROGRESS_BYTES = 64 * 1024 * 1024
PTG2_DEFAULT_DOWNLOAD_RETRIES = 4
PTG2_DEFAULT_DOWNLOAD_RETRY_DELAY_SECONDS = 2.0
PTG2_DEFAULT_RANGE_DOWNLOADS = True
PTG2_DEFAULT_RANGE_DOWNLOAD_TASKS = 4
PTG2_DEFAULT_RANGE_DOWNLOAD_CHUNK_BYTES = 128 * 1024 * 1024
PTG2_DEFAULT_RANGE_DOWNLOAD_MIN_BYTES = 512 * 1024 * 1024
PTG2_DEFAULT_INDEX_TASKS = 4
PTG2_DEFAULT_KEEP_PARTIAL_ARTIFACTS = False
PTG2_DEFAULT_DEFER_LOGICAL_HASH_BYTES = 1024 * 1024 * 1024
PTG2_DEFAULT_PROVIDER_REF_BATCH_ROWS = 5000
PTG2_DEFAULT_PROVIDER_SET_INLINE_NPI_LIMIT = 0
PTG2_DEFAULT_PROVIDER_BUCKET_COUNT = 64
PTG2_DEFAULT_PROVIDER_CACHE_MEMORY_REFS = 65536
PTG2_DEFAULT_COPY_UPSERT_ROWS = 250
PTG2_DEFAULT_DIRECT_COPY_SERVING_RATE = False
PTG2_DEFAULT_STREAMING_DEDUPE = False
PTG2_DEFAULT_SERVING_ONLY_IMPORT = True
PTG2_DEFAULT_STAGE_SERVING_AS_FINAL = True
PTG2_DEFAULT_FAST_FINAL_REBUILD = False
PTG2_DEFAULT_STAGE_INDEXES = False
PTG2_DEFAULT_UNLOGGED_STAGE = True
PTG2_DEFAULT_STAGE_COPY_DEDUPE = False
PTG2_DEFAULT_STREAM_BUFFER_BYTES = 4 * 1024 * 1024
PTG2_DEFAULT_FAST_PROVIDER_UNION = False
PTG2_DEFAULT_EXPECTED_IN_NETWORK_ITEMS = 0
PTG2_DEFAULT_JSON_DECODER_ITERATOR = True
PTG2_DEFAULT_ISAL_GZIP = False
PTG2_DEFAULT_RUST_SCANNER = True
PTG2_DEFAULT_RUST_COMPACT_SERVING = True
PTG2_DEFAULT_HASH_MODE = "checksum64"

PTG2_V3_FINALIZER_MAX_WORKERS = 64
PTG2_V3_FINALIZER_MIN_IDENTITY_MAP_MAX_BYTES = 64 * 1024 * 1024
PTG2_V3_FINALIZER_MAX_IDENTITY_MAP_MAX_BYTES = 512 * 1024 * 1024 * 1024
PTG2_V3_FINALIZER_MIN_SORT_MEMORY_BYTES_PER_WORKER = 16 * 1024 * 1024
PTG2_V3_FINALIZER_MAX_TOTAL_SORT_MEMORY_BYTES = 256 * 1024 * 1024 * 1024
PTG2_V3_FINALIZER_MIN_UNBUDGETED_MEMORY_BYTES = 1024 * 1024 * 1024
PTG2_V3_FINALIZER_CONFIGURED_MEMORY_NUMERATOR = 3
PTG2_V3_FINALIZER_CONFIGURED_MEMORY_DENOMINATOR = 4

PTG2_STAGE_COPY_DEDUPE_DEFAULT_KINDS = frozenset(
    {
        "procedure",
        "price_code_set",
        "price_atom",
        "price_set_entry",
        "provider_set",
        "provider_set_component",
        "provider_group_member",
        "provider_set_entry",
    }
)


_PTG_LANE_ENV_OVERRIDES: contextvars.ContextVar[Mapping[str, str]] = contextvars.ContextVar(
    "ptg_lane_env_overrides",
    default={},
)


def ptg_lane_env_overrides() -> Mapping[str, str]:
    """Return active task-local PTG lane overrides without reading global os.environ."""
    return _PTG_LANE_ENV_OVERRIDES.get()


def ptg_env_get(name: str, default: str | None = None) -> str | None:
    """Resolve one PTG setting from task-local lane overrides first, then process env."""
    overrides_by_name = _PTG_LANE_ENV_OVERRIDES.get()
    if name in overrides_by_name:
        return overrides_by_name[name]
    return os.getenv(name, default)


@contextmanager
def scoped_ptg_lane_overrides(overrides_by_name: Mapping[str, str]) -> Generator[None]:
    """Bind task-local PTG lane overrides for the current async/thread context only."""
    if not overrides_by_name:
        yield
        return
    merged_by_name = {**_PTG_LANE_ENV_OVERRIDES.get(), **overrides_by_name}
    token = _PTG_LANE_ENV_OVERRIDES.set(merged_by_name)
    try:
        yield
    finally:
        _PTG_LANE_ENV_OVERRIDES.reset(token)


def _is_env_enabled(name: str, default: bool = False) -> bool:
    raw = ptg_env_get(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


_env_bool = _is_env_enabled


def is_provider_graph_v4_enabled(override: bool | None = None) -> bool:
    """Resolve whether PTG imports use provider-graph V4, defaulting to enabled."""
    if override is not None:
        if not isinstance(override, bool):
            raise ValueError("provider_graph_v4 override must be a boolean")
        return override
    raw = ptg_env_get(PTG2_PROVIDER_GRAPH_V4_ENV)
    if raw is None:
        return PTG2_DEFAULT_PROVIDER_GRAPH_V4
    normalized = str(raw).strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid {PTG2_PROVIDER_GRAPH_V4_ENV}={raw!r}; expected one of true/false/1/0/yes/no/on/off")


def _env_int(name: str, default: int) -> int:
    raw = ptg_env_get(name)
    if raw is None:
        return default
    try:
        return int(str(raw).strip())
    except ValueError:
        return default


def _should_auto_activate_ptg2_candidates() -> bool:
    """Return whether a validated strict-V3 candidate should become live."""

    if _env_bool(PTG2_AUTO_ACTIVATE_CANDIDATES_ENV, False):
        raise ValueError(
            f"{PTG2_AUTO_ACTIVATE_CANDIDATES_ENV}=true is unsupported; "
            "strict V3 candidates require an audited control-plane activation"
        )
    return False


def _ptg2_snapshot_arch_from_env() -> str:
    raw = ptg_env_get(PTG2_SNAPSHOT_ARCH_ENV)
    if raw is None or not str(raw).strip():
        return PTG2_SNAPSHOT_ARCH_POSTGRES_BINARY_V3
    normalized = str(raw).strip().lower()
    if normalized != PTG2_SNAPSHOT_ARCH_POSTGRES_BINARY_V3:
        raise ValueError(
            f"Unsupported {PTG2_SNAPSHOT_ARCH_ENV}={raw!r}; "
            f"only {PTG2_SNAPSHOT_ARCH_POSTGRES_BINARY_V3!r} is supported; "
            "reimport legacy snapshots"
        )
    return PTG2_SNAPSHOT_ARCH_POSTGRES_BINARY_V3


def _is_postgres_binary_snapshot_arch(arch_version: str | None) -> bool:
    return arch_version in PTG2_POSTGRES_BINARY_SNAPSHOT_ARCHES


def _is_postgres_binary_v3_arch(arch_version: str | None) -> bool:
    return arch_version == PTG2_SNAPSHOT_ARCH_POSTGRES_BINARY_V3


_is_postgres_binary_v3_snapshot_arch = _is_postgres_binary_v3_arch


def _uses_postgres_binary_provider_membership_graph(arch_version: str | None) -> bool:
    return arch_version in PTG2_POSTGRES_BINARY_PROVIDER_MEMBERSHIP_ARCHES


def _uses_ptg2_stage_copy_dedupe(kind: str) -> bool:
    if kind in PTG2_STAGE_COPY_DEDUPE_DEFAULT_KINDS:
        return True
    return PTG2_DEFAULT_STAGE_COPY_DEDUPE


def _use_serving_only_import() -> bool:
    return PTG2_DEFAULT_SERVING_ONLY_IMPORT


def _use_stage_serving_as_final() -> bool:
    return PTG2_DEFAULT_STAGE_SERVING_AS_FINAL and _use_serving_only_import()


def _use_compact_serving_table() -> bool:
    return _env_bool(
        PTG2_COMPACT_SERVING_TABLE_ENV,
        _use_serving_only_import(),
    )


def _use_rust_compact_serving() -> bool:
    return PTG2_DEFAULT_RUST_COMPACT_SERVING and PTG2_DEFAULT_RUST_SCANNER


def _stream_buffer_bytes() -> int:
    return max(PTG2_DEFAULT_STREAM_BUFFER_BYTES, 64 * 1024)


def _download_progress_interval_bytes() -> int:
    return max(PTG2_DEFAULT_DOWNLOAD_PROGRESS_BYTES, 1024 * 1024)


def _range_download_chunk_bytes() -> int:
    return max(PTG2_DEFAULT_RANGE_DOWNLOAD_CHUNK_BYTES, 1024 * 1024)


def _range_download_tasks() -> int:
    return max(PTG2_DEFAULT_RANGE_DOWNLOAD_TASKS, 1)


def _range_download_min_bytes() -> int:
    return max(PTG2_DEFAULT_RANGE_DOWNLOAD_MIN_BYTES, 1)


def _download_retry_count() -> int:
    return max(PTG2_DEFAULT_DOWNLOAD_RETRIES, 0)


def _download_retry_delay_seconds() -> float:
    return max(float(PTG2_DEFAULT_DOWNLOAD_RETRY_DELAY_SECONDS), 0.0)
