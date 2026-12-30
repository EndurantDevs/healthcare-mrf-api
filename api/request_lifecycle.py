# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Keep request session cleanup in the task that acquired its context tokens."""

from __future__ import annotations

import json
import math
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any

import meteorjson as orjson
from sanic import Sanic
from sanic.response import types as sanic_response_types

from db.connection import db

_ORJSON_OPTIONS = orjson.OPT_NON_STR_KEYS | orjson.OPT_PASSTHROUGH_DATETIME
_FALLBACK_JSON_DUMPS = sanic_response_types.JSONResponse._dumps


def _decimal_or_fallback_default(user_default: Any) -> Any:
    """Serialize finite Decimals as JSON numbers like Sanic's ujson encoder."""

    def _encode_value(value: Any) -> Any:
        if isinstance(value, Decimal):
            numeric_value = float(value)
            if math.isfinite(numeric_value):
                return numeric_value
            raise TypeError("Non-finite Decimal requires fallback encoder")
        if user_default is not None:
            return user_default(value)
        raise TypeError(f"Type is not JSON serializable: {type(value).__name__}")

    return _encode_value


_DEFAULT_ORJSON_ENCODER = _decimal_or_fallback_default(None)
_STR_ORJSON_ENCODER = _decimal_or_fallback_default(str)


def _fallback_dumps(payload_body: Any, *, default: Any = None, **kwargs: Any) -> bytes | str:
    try:
        if default is None:
            return _FALLBACK_JSON_DUMPS(payload_body, **kwargs)
        return _FALLBACK_JSON_DUMPS(payload_body, default=default, **kwargs)
    except TypeError:
        return json.dumps(payload_body, default=default, **kwargs)


def encode_json_response(
    payload_body: Any,
    *,
    default: Any = None,
    **kwargs: Any,
) -> bytes | str:
    """Encode JSON responses via native orjson bytes while preserving numeric Decimals."""

    if not kwargs:
        if default is None:
            encoder_default = _DEFAULT_ORJSON_ENCODER
        elif default is str:
            encoder_default = _STR_ORJSON_ENCODER
        else:
            encoder_default = _decimal_or_fallback_default(default)
        try:
            return orjson.dumps(payload_body, default=encoder_default, option=_ORJSON_OPTIONS)
        except orjson.JSONEncodeError:
            return _fallback_dumps(payload_body, default=default)
    return _fallback_dumps(payload_body, default=default, **kwargs)


@asynccontextmanager
async def _request_session_cleanup(request):
    failure = None
    try:
        yield
    except BaseException as exc:
        failure = exc
        raise
    finally:
        try:
            await db._close_request_session(request, success=False)
        except BaseException as cleanup_failure:
            if failure is None:
                raise
            failure.add_note("Request session cleanup failed: " + type(cleanup_failure).__name__)


class RequestLifecycleSanic(Sanic):
    """Retain response middleware's commit decision and roll back orphaned sessions."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Default Sanic response serialization to native orjson bytes."""

        kwargs.setdefault("dumps", encode_json_response)
        super().__init__(*args, **kwargs)

    async def handle_request(self, request):
        """Close any session left behind by a failed or cancelled request."""
        async with _request_session_cleanup(request):
            await super().handle_request(request)

    async def handle_exception(self, request, exception, run_middleware=True):
        """Cover exception handling entered directly by either transport."""
        async with _request_session_cleanup(request):
            await super().handle_exception(request, exception, run_middleware)

    @classmethod
    def serve(cls, primary=None, *, app_loader=None, factory=None) -> None:
        """Propagate any lazy worker AppLoader attached to primary during app.run()."""
        if app_loader is None and factory is None and primary is not None:
            app_loader = getattr(getattr(primary, "ctx", None), "_worker_app_loader", None)
        super().serve(primary=primary, app_loader=app_loader, factory=factory)
