# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HTTP endpoint exposing portable cross-machine serving epochs."""

from __future__ import annotations

from typing import Any

from sanic import Blueprint, response
from sqlalchemy.exc import SQLAlchemyError

from api.serving_epochs import get_serving_epochs, serving_epochs_payload

blueprint = Blueprint("serving_epochs", url_prefix="/serving-epochs", version=1)

_NO_STORE_HEADERS = {"Cache-Control": "no-store"}


@blueprint.get("", strict_slashes=False, name="serving_epochs.get")
async def read_serving_epochs(request: Any):
    """Return opaque portable serving-epoch digests for all public read domains."""

    session = getattr(getattr(request, "ctx", None), "sa_session", None)
    if session is None:
        return response.json(
            {"error": "serving_epochs_unavailable"},
            status=503,
            headers=_NO_STORE_HEADERS,
        )
    try:
        epochs = await get_serving_epochs(session)
    except SQLAlchemyError, ConnectionRefusedError, OSError:
        return response.json(
            {"error": "serving_epochs_unavailable"},
            status=503,
            headers=_NO_STORE_HEADERS,
        )
    return response.json(
        serving_epochs_payload(epochs),
        status=200,
        headers=_NO_STORE_HEADERS,
    )
