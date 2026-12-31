# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Container-aware concurrency and memory sizing for network publication workers."""

from __future__ import annotations

from pathlib import Path

_DEFAULT_CGROUP_ROOT = Path("/sys/fs/cgroup")
_GIB = 1024 * 1024 * 1024
_BUFFER_STEP_BYTES = 256 * 1024 * 1024
_UNLIMITED_MEMORY_THRESHOLD = 1 << 60


def _read_text_or_none(path: Path) -> str | None:
    try:
        return path.read_text(encoding="ascii").strip()
    except OSError:
        return None


def cgroup_cpu_limit(cgroup_root: Path = _DEFAULT_CGROUP_ROOT) -> int | None:
    """Return the explicit container CPU limit as whole cores, or None when unbounded."""
    v2_cpu = _read_text_or_none(cgroup_root / "cpu.max")
    if v2_cpu:
        parts = v2_cpu.split()
        if len(parts) == 2 and parts[0] != "max":
            try:
                quota = int(parts[0])
                period = int(parts[1])
            except ValueError:
                quota = period = 0
            if quota > 0 and period > 0:
                return max(1, quota // period)
    v1_quota = _read_text_or_none(cgroup_root / "cpu" / "cpu.cfs_quota_us")
    v1_period = _read_text_or_none(cgroup_root / "cpu" / "cpu.cfs_period_us")
    if v1_quota and v1_period:
        try:
            quota = int(v1_quota)
            period = int(v1_period)
        except ValueError:
            quota = period = 0
        if quota > 0 and period > 0:
            return max(1, quota // period)
    return None


def cgroup_memory_limit_bytes(cgroup_root: Path = _DEFAULT_CGROUP_ROOT) -> int | None:
    """Return the explicit container memory limit in bytes, or None when unbounded."""
    for relative in ("memory.max", "memory/memory.limit_in_bytes"):
        raw = _read_text_or_none(cgroup_root / relative)
        if not raw or raw == "max":
            continue
        try:
            limit_bytes = int(raw)
        except ValueError:
            continue
        if 0 < limit_bytes < _UNLIMITED_MEMORY_THRESHOLD:
            return limit_bytes
    return None


def scaled_worker_count(
    base: int,
    *,
    cpu_divisor: float,
    minimum: int,
    maximum: int,
    cpu_limit: int | None = None,
) -> int:
    """Scale a worker concurrency bound from container CPU limits while keeping <=4-CPU defaults exact."""
    effective_cpus = cgroup_cpu_limit() if cpu_limit is None else cpu_limit
    if effective_cpus is None or effective_cpus <= 4:
        return base
    scaled = int(effective_cpus // cpu_divisor)
    return max(minimum, min(maximum, max(base, scaled)))


def scaled_batch_buffer_bytes(*, memory_limit_bytes: int | None = None) -> int:
    """Scale batch resolver in-memory graph budget from container memory limit (2 GiB to 6 GiB)."""
    effective_bytes = cgroup_memory_limit_bytes() if memory_limit_bytes is None else memory_limit_bytes
    if effective_bytes is None or effective_bytes <= 16 * _GIB:
        return 2 * _GIB
    target = (effective_bytes // 8) // _BUFFER_STEP_BYTES * _BUFFER_STEP_BYTES
    return max(2 * _GIB, min(6 * _GIB, target))
