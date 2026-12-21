# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Execute profile COPY upserts on an active transaction connection when present."""

from __future__ import annotations

from typing import Any, Awaitable, Callable

from db.connection import ConnectionProxy


async def copy_upsert_chunk(
    database: Any,
    model: Any,
    rows: list[dict[str, Any]],
    key: str,
    *,
    copy_on_connection: Callable[[Any, Any, list[dict[str, Any]], str], Awaitable[None]],
    unavailable_error: type[Exception],
) -> None:
    """Reuse an owned transaction connection to preserve atomicity and avoid lock deadlocks."""
    binding_lookup = getattr(database, "_transaction_binding", None)
    binding = binding_lookup() if callable(binding_lookup) else None
    if binding is not None and not getattr(binding, "borrowed", False):
        async with binding.session.begin_nested():
            sa_connection = await binding.session.connection()
            raw_connection = await sa_connection.get_raw_connection()
            connection = ConnectionProxy(database, binding.session, raw_connection)
            try:
                await copy_on_connection(connection, model, rows, key)
            except NotImplementedError as exc:
                raise unavailable_error(str(exc)) from exc
        return
    async with database.acquire() as connection:
        try:
            await copy_on_connection(connection, model, rows, key)
        except NotImplementedError as exc:
            raise unavailable_error(str(exc)) from exc
