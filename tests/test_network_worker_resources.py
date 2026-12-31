# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit coverage for container cgroup CPU and memory scaling helpers."""

from __future__ import annotations

from process import network_worker_resources as resources

_GIB = 1024 * 1024 * 1024


def test_cgroup_v2_cpu_and_memory_limits_parse_and_scale(tmp_path):
    """Parse finite cgroup v2 quotas and keep <=4-CPU defaults unchanged."""
    (tmp_path / "cpu.max").write_text("1200000 100000\n", encoding="ascii")
    (tmp_path / "memory.max").write_text(f"{48 * _GIB}\n", encoding="ascii")

    cpu_limit = resources.cgroup_cpu_limit(tmp_path)
    mem_limit = resources.cgroup_memory_limit_bytes(tmp_path)
    assert cpu_limit == 12
    assert mem_limit == 48 * _GIB
    assert resources.scaled_worker_count(6, cpu_divisor=1, minimum=6, maximum=12, cpu_limit=cpu_limit) == 12
    assert resources.scaled_worker_count(2, cpu_divisor=2, minimum=2, maximum=6, cpu_limit=cpu_limit) == 6
    assert resources.scaled_worker_count(4, cpu_divisor=2, minimum=4, maximum=6, cpu_limit=4) == 4
    assert resources.scaled_batch_buffer_bytes(memory_limit_bytes=mem_limit) == 6 * _GIB
    assert resources.scaled_batch_buffer_bytes(memory_limit_bytes=24 * _GIB) == 3 * _GIB
    assert resources.scaled_batch_buffer_bytes(memory_limit_bytes=12 * _GIB) == 2 * _GIB


def test_cgroup_v1_and_unbounded_limits_fall_back_safely(tmp_path):
    """Support cgroup v1 files and return None for unbounded or missing limits."""
    (tmp_path / "cpu.max").write_text("max 100000\n", encoding="ascii")
    (tmp_path / "memory.max").write_text("max\n", encoding="ascii")
    assert resources.cgroup_cpu_limit(tmp_path) is None
    assert resources.cgroup_memory_limit_bytes(tmp_path) is None

    (tmp_path / "cpu").mkdir()
    (tmp_path / "memory").mkdir()
    (tmp_path / "cpu" / "cpu.cfs_quota_us").write_text("800000\n", encoding="ascii")
    (tmp_path / "cpu" / "cpu.cfs_period_us").write_text("100000\n", encoding="ascii")
    (tmp_path / "memory" / "memory.limit_in_bytes").write_text(f"{24 * _GIB}\n", encoding="ascii")
    assert resources.cgroup_cpu_limit(tmp_path) == 8
    assert resources.cgroup_memory_limit_bytes(tmp_path) == 24 * _GIB
