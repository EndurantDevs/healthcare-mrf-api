# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Modular helpers and route implementations for the NPI endpoint package."""

from __future__ import annotations

from typing import Any


def npi_endpoint() -> Any:
    """Return the live ``api.endpoint.npi`` module so runtime test monkeypatches stay active."""
    from api.endpoint import npi

    return npi


__all__ = ["npi_endpoint"]
