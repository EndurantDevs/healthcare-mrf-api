from __future__ import annotations

import textwrap
from pathlib import Path


def _sigterm_ignoring_child_source(pid_environment_name: str, *, pid_path: Path | None = None) -> str:
    pid_expr = repr(str(pid_path)) if pid_path is not None else f"os.environ[{pid_environment_name!r}]"
    return textwrap.dedent(
        f"""
        import os
        import signal
        import time
        from pathlib import Path

        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        Path({pid_expr}).write_text(str(os.getpid()))
        while True:
            time.sleep(1)
        """
    )


def _blocking_scanner_source(parent_pid_path: Path, child_pid_path: Path) -> str:
    child_source = _sigterm_ignoring_child_source("PTG_SCANNER_CHILD_PID", pid_path=child_pid_path)
    return f"""\
#!/usr/bin/env python3
import os
import subprocess
import sys
import time
from pathlib import Path

subprocess.Popen([sys.executable, "-c", {child_source!r}])
Path({str(parent_pid_path)!r}).write_text(str(os.getpid()))
while True:
    time.sleep(1)
"""


def _retrying_scanner_source(
    parent_pid_path: Path,
    child_pid_path: Path,
    term_seen_path: Path,
    output_path: Path,
    attempts_path: Path,
) -> str:
    child_source = _sigterm_ignoring_child_source("PTG_SCANNER_CHILD_PID", pid_path=child_pid_path)
    return f"""\
#!/usr/bin/env python3
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

attempts_path = Path({str(attempts_path)!r})
attempt = int(attempts_path.read_text()) + 1 if attempts_path.exists() else 1
attempts_path.write_text(str(attempt))
output_path = Path({str(output_path)!r})

if attempt == 1:
    def hold_sigterm(_signal_number, _frame):
        Path({str(term_seen_path)!r}).write_text("term")

    signal.signal(signal.SIGTERM, hold_sigterm)
    subprocess.Popen([sys.executable, "-c", {child_source!r}])
    Path({str(parent_pid_path)!r}).write_text(str(os.getpid()))
    while True:
        output_path.write_text("first-active")
        time.sleep(0.01)

def emit(kind, payload):
    encoded = json.dumps(payload, separators=(",", ":")).encode("ascii")
    sys.stdout.buffer.write(
        kind.encode("ascii")
        + b"\\t"
        + str(len(encoded)).encode("ascii")
        + b"\\n"
        + encoded
        + b"\\n"
    )
    sys.stdout.buffer.flush()

output_path.write_text("retry-complete")
emit(
    "scanner_config",
    {{
        "snapshot_arch": "postgres_binary_v3",
        "storage_generation": "shared_blocks_v3",
        "serving_row_semantics": "source_multiset_v1",
        "serving_run_format": "ptg2_v3_serving_run",
        "serving_run_version": 1,
    }},
)
emit("scanner_summary", {{"attempt": attempt}})
"""


_RETRYING_CONVERTER_SOURCE = f"""\
#!/usr/bin/env python3
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

attempts_path = Path(os.environ["PTG_CONVERTER_ATTEMPTS"])
attempt = int(attempts_path.read_text()) + 1 if attempts_path.exists() else 1
attempts_path.write_text(str(attempt))
if attempt == 1:
    def hold_sigterm(_signal_number, _frame):
        Path(os.environ["PTG_CONVERTER_TERM_SEEN"]).write_text("term")

    signal.signal(signal.SIGTERM, hold_sigterm)
    subprocess.Popen(
        [sys.executable, "-c", {_sigterm_ignoring_child_source("PTG_CONVERTER_CHILD_PID")!r}]
    )
    Path(os.environ["PTG_CONVERTER_PARENT_PID"]).write_text(str(os.getpid()))
    while True:
        time.sleep(1)
sys.stdout.buffer.write(b"converted")
sys.stdout.buffer.flush()
"""


_RETRYING_FINALIZER_SOURCE = f"""\
#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import time
from pathlib import Path

arguments = sys.argv[1:]
output = Path(arguments[arguments.index("--finalize-v3-runs") + 1])
attempts_path = Path(os.environ["PTG_FINALIZER_ATTEMPTS"])
attempt = int(attempts_path.read_text()) + 1 if attempts_path.exists() else 1
attempts_path.write_text(str(attempt))
output.mkdir()
(output / "committed.marker").write_text(str(attempt))
if attempt == 1:
    staging = output.parent / (
        f".{{output.name}}.ptg2-finalizer-{{os.getpid()}}-0000.tmp"
    )
    staging.mkdir()
    subprocess.Popen(
        [sys.executable, "-c", {_sigterm_ignoring_child_source("PTG_FINALIZER_CHILD_PID")!r}]
    )
    Path(os.environ["PTG_FINALIZER_PARENT_PID"]).write_text(str(os.getpid()))
    while True:
        time.sleep(1)

def argument_value(name):
    return int(arguments[arguments.index(name) + 1])

resources = {{
    "contract": "ptg2_v3_finalizer_resources_v1",
    "workers": argument_value("--workers"),
    "identity_map_max_bytes": argument_value("--identity-map-max-bytes"),
    "total_sort_memory_bytes": argument_value("--total-sort-memory-bytes"),
    "sort_memory_scope": "process_total_across_workers_v1",
}}
sync_metrics = {{
    "sync_calls": 0,
    "sync_bytes": 0,
    "sync_seconds": 0.0,
    "sync_max_seconds": 0.0,
    "skipped_sync_calls": 1,
    "skipped_sync_bytes": 1,
}}
summary = {{
    "format": "ptg2_v3_direct_finalizer_v3",
    "storage_generation": "shared_blocks_v3",
    "cold_lookup_contract": "ptg_v3_cold_v2",
    "shared_block_layout": "dense_shared_blocks_v3",
    "source_count": 1,
    "output_directory": str(output.resolve()),
    "resource_configuration": resources,
    "scratch_durability": {{
        "contract": "ptg2_v3_scratch_durability_v1",
        "policy": arguments[arguments.index("--scratch-durability") + 1],
        "scope": "selected_rebuildable_categories_v1",
        "atomic_directory_publish": True,
        "sync_bytes_definition": "logical_file_bytes_presented_to_sync_all_v1",
        "sync_seconds_definition": "cumulative_elapsed_around_sync_all_calls_v1",
        "sync_max_seconds_definition": "maximum_single_sync_all_call_elapsed_v1",
        "crash_recovery": "caller_discards_and_rebuilds_uncommitted_attempt_v1",
        "categories": {{
            "assigned_final_runs": sync_metrics,
            "price_copy_output": sync_metrics,
            "serving_copy_output": sync_metrics,
        }},
        "selected_total": {{
            **sync_metrics,
            "skipped_sync_calls": 3,
            "skipped_sync_bytes": 3,
        }},
    }},
    "price_key_map": {{
        "copy_format": "postgresql_binary_copy",
        "row_count": 1,
        "dense_price_ordering": "minimum_negotiated_rate_then_global_id_128_v1",
        "keys_unique_dense_contiguous": True,
        "source_ids_exact_match": True,
    }},
    "dense_keys": {{
        "price": {{
            "count": 1,
            "ordering": "minimum_negotiated_rate_then_global_id_128_v1",
        }}
    }},
    "blocks": {{
        "serving": {{
            "copy_bytes": 1,
            "copy_sha256": "a" * 64,
            "artifact_record_counts": {{
                "by_code_provider_shard_v1": 1,
                "by_code_price_page_v4": 1,
                "provider_set_count_dictionary": 1,
                "provider_set_codes_v3": 1,
                "provider_set_page_v3_s2": 1,
            }}
        }},
        "price_dictionary": {{
            "copy_bytes": 1,
            "copy_sha256": "b" * 64,
            "artifact_record_counts": {{"by_code_price_dictionary": 1}}
        }},
    }},
}}
encoded = json.dumps(summary, separators=(",", ":")).encode("ascii")
sys.stdout.buffer.write(
    b"v3_finalizer_summary\\t"
    + str(len(encoded)).encode("ascii")
    + b"\\n"
    + encoded
)
sys.stdout.buffer.flush()
"""


def _write_executable(path: Path, source: str) -> Path:
    path.write_text(textwrap.dedent(source), encoding="utf-8")
    path.chmod(0o755)
    return path


def write_blocking_scanner_binary(
    tmp_path: Path,
    *,
    parent_pid_path: Path | None = None,
    child_pid_path: Path | None = None,
) -> Path:
    """Write a blocking fake scanner script bound to explicit fixture paths."""
    return _write_executable(
        tmp_path / "blocking-scanner",
        _blocking_scanner_source(
            parent_pid_path or (tmp_path / "scanner-parent.pid"),
            child_pid_path or (tmp_path / "scanner-child.pid"),
        ),
    )


def write_retrying_scanner_binary(
    tmp_path: Path,
    *,
    parent_pid_path: Path | None = None,
    child_pid_path: Path | None = None,
    term_seen_path: Path | None = None,
    output_path: Path | None = None,
    attempts_path: Path | None = None,
) -> Path:
    """Write a retrying fake scanner script bound to explicit fixture paths."""
    return _write_executable(
        tmp_path / "retrying-scanner",
        _retrying_scanner_source(
            parent_pid_path or (tmp_path / "scanner-parent.pid"),
            child_pid_path or (tmp_path / "scanner-child.pid"),
            term_seen_path or (tmp_path / "scanner-term-seen"),
            output_path or (tmp_path / "scanner-output"),
            attempts_path or (tmp_path / "scanner-attempts"),
        ),
    )


def write_retrying_converter_binary(tmp_path: Path) -> Path:
    return _write_executable(tmp_path / "retrying-converter", _RETRYING_CONVERTER_SOURCE)


def write_retrying_finalizer_binary(tmp_path: Path) -> Path:
    return _write_executable(tmp_path / "test-finalizer", _RETRYING_FINALIZER_SOURCE)
