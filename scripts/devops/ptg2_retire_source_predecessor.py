#!/usr/bin/env python3
# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Dry-run validate or retire one exact PTG2 predecessor rollback retention set."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any


def _bootstrap_import_path() -> None:
    root = Path(__file__).resolve().parents[2]
    for path in (root, Path("/opt")):
        if path.exists():
            sys.path.insert(0, str(path))


_bootstrap_import_path()


def _db_connection():
    from db.connection import db

    return db


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-key", required=True, help="Source key owning the current and predecessor snapshots.")
    parser.add_argument("--current-snapshot-id", required=True, help="Active successor snapshot id.")
    parser.add_argument("--predecessor-snapshot-id", required=True, help="Predecessor snapshot id to retire.")
    parser.add_argument(
        "--rollback-pin-mode",
        choices=("absent", "owned"),
        default="absent",
        help="Whether an owned rollback pin must be removed ('owned') or none may exist ('absent').",
    )
    parser.add_argument("--rollback-owner-id", default=None, help="Owner id required when rollback-pin-mode is owned.")
    parser.add_argument("--actor", required=True, help="Operator or automation actor recorded in the audit row.")
    parser.add_argument("--reason", required=True, help="Human-readable reason for retiring rollback retention.")
    parser.add_argument("--idempotency-key", required=True, help="Unique idempotency key for this retirement request.")
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Execute predecessor retirement transaction. Default validates request coordinates only.",
    )
    return parser


async def _execute_retirement(cli_args: argparse.Namespace) -> dict[str, Any]:
    from process.ptg_parts.source_snapshot_predecessor_retirement import (
        normalized_predecessor_retirement_request,
        retire_ptg2_source_predecessor,
    )

    request_kwargs = {
        "source_key": cli_args.source_key,
        "current_snapshot_id": cli_args.current_snapshot_id,
        "predecessor_snapshot_id": cli_args.predecessor_snapshot_id,
        "rollback_pin_mode": cli_args.rollback_pin_mode,
        "rollback_owner_id": cli_args.rollback_owner_id,
        "actor": cli_args.actor,
        "reason": cli_args.reason,
        "idempotency_key": cli_args.idempotency_key,
    }
    if not cli_args.execute:
        normalized = normalized_predecessor_retirement_request(**request_kwargs)
        return {
            "executed": False,
            "source_key": normalized.source_key,
            "current_snapshot_id": normalized.current_snapshot_id,
            "predecessor_snapshot_id": normalized.predecessor_snapshot_id,
            "rollback_pin_mode": normalized.rollback_pin_mode,
            "rollback_owner_id": normalized.rollback_owner_id,
            "actor": normalized.actor,
            "reason": normalized.reason,
            "idempotency_key": normalized.idempotency_key,
            "request_digest": normalized.request_digest,
        }
    report = await retire_ptg2_source_predecessor(**request_kwargs)
    return {**report, "executed": True}


def main(argv: list[str] | None = None) -> int:
    """Run the predecessor retirement CLI and print its JSON report."""
    args = _build_parser().parse_args(argv)
    try:
        output = asyncio.run(_execute_retirement(args))
        print(json.dumps(output, indent=2, sort_keys=True, default=str))
        return 0
    finally:
        if args.execute:
            asyncio.run(_db_connection().disconnect())


if __name__ == "__main__":
    raise SystemExit(main())
