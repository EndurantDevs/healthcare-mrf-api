# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for transaction-scoped profile COPY upserts and ordinary handoff gating."""

from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from db.connection import ConnectionProxy
from process import source_profile_result_archive as archive
from process.provider_profile_copy_upsert import copy_upsert_chunk


class _CopyUnavailable(RuntimeError):
    pass


class _NestedSession:
    def __init__(self, raw_connection):
        self.raw_connection = raw_connection
        self.nested_entered = 0
        self.nested_rolled_back = 0

    @asynccontextmanager
    async def begin_nested(self):
        self.nested_entered += 1
        try:
            yield self
        except Exception:
            self.nested_rolled_back += 1
            raise

    async def connection(self):
        raw_connection = self.raw_connection

        class _Connection:
            async def get_raw_connection(self):
                return raw_connection

        return _Connection()


async def test_copy_upsert_chunk_reuses_active_transaction_connection():
    raw_connection = SimpleNamespace(driver_connection=object())
    session = _NestedSession(raw_connection)
    transaction_binding = SimpleNamespace(session=session, borrowed=False)
    acquire_calls = []

    class _Database:
        def _transaction_binding(self):
            return transaction_binding

        @asynccontextmanager
        async def acquire(self):
            acquire_calls.append(True)
            yield None

    seen_connections = []

    async def copy_on_connection(proxy_connection, target_model, upsert_rows, conflict_column):
        seen_connections.append((proxy_connection, target_model, upsert_rows, conflict_column))

    await copy_upsert_chunk(
        _Database(),
        "model",
        [{"id": "1"}],
        "id",
        copy_on_connection=copy_on_connection,
        unavailable_error=_CopyUnavailable,
    )

    assert not acquire_calls
    assert session.nested_entered == 1
    assert session.nested_rolled_back == 0
    assert len(seen_connections) == 1
    proxy_connection, target_model, upsert_rows, conflict_column = seen_connections[0]
    assert isinstance(proxy_connection, ConnectionProxy)
    assert proxy_connection.raw_connection is raw_connection
    assert (target_model, upsert_rows, conflict_column) == ("model", [{"id": "1"}], "id")


async def test_copy_upsert_chunk_rolls_back_only_savepoint_on_not_implemented():
    session = _NestedSession(SimpleNamespace(driver_connection=object()))
    transaction_binding = SimpleNamespace(session=session, borrowed=False)

    class _Database:
        def _transaction_binding(self):
            return transaction_binding

    async def failing_copy(connection, model, rows, key):
        raise NotImplementedError("copy unsupported")

    with pytest.raises(_CopyUnavailable, match="copy unsupported"):
        await copy_upsert_chunk(
            _Database(),
            "model",
            [{"id": "1"}],
            "id",
            copy_on_connection=failing_copy,
            unavailable_error=_CopyUnavailable,
        )

    assert session.nested_entered == 1
    assert session.nested_rolled_back == 1


@pytest.mark.parametrize(
    ("has_ledger", "has_source_rows", "expected"),
    [
        (False, False, False),
        (True, False, False),
        (True, True, True),
    ],
)
async def test_is_native_handoff_required_checks_recorded_source_preparations(has_ledger, has_source_rows, expected):
    responses = [has_ledger] + ([has_source_rows] if has_ledger else [])
    session = SimpleNamespace(
        in_transaction=lambda: True,
        scalar=AsyncMock(side_effect=responses),
    )

    result = await archive.is_native_handoff_required(session, "mrf")

    assert result is expected
    assert session.scalar.await_count == len(responses)
