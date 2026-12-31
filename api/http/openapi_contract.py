# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Declarative OpenAPI query-parameter metadata for HTTP route handlers."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol


class QueryParamDecorator(Protocol):
    """Identity decorator that records declared query-parameter names on a handler."""

    def __call__[HandlerT: Callable[..., Any]](self, handler: HandlerT) -> HandlerT: ...


def openapi_query_params(*names: str) -> QueryParamDecorator:
    """Attach documented OpenAPI query-parameter names to a handler with zero runtime overhead."""
    if not names:
        raise ValueError("openapi_query_params requires at least one parameter name")
    normalized_names: list[str] = []
    seen_names: set[str] = set()
    for raw_name in names:
        if not isinstance(raw_name, str) or not raw_name.strip() or raw_name != raw_name.strip():
            raise ValueError(f"OpenAPI query parameter name must be a non-empty trimmed string: {raw_name!r}")
        if raw_name in seen_names:
            raise ValueError(f"Duplicate OpenAPI query parameter declaration: {raw_name!r}")
        seen_names.add(raw_name)
        normalized_names.append(raw_name)
    declared_params = tuple(normalized_names)

    def _attach_openapi_query_params[HandlerT: Callable[..., Any]](handler: HandlerT) -> HandlerT:
        existing_params: tuple[str, ...] = getattr(handler, "__openapi_query_params__", ())
        merged_params = tuple(dict.fromkeys((*existing_params, *declared_params)))
        setattr(handler, "__openapi_query_params__", merged_params)
        return handler

    return _attach_openapi_query_params
