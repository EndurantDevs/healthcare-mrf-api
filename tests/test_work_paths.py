# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for shared HLTHPRT_WORK_ROOT path resolution."""

from __future__ import annotations

from pathlib import Path

import pytest

from process.work_paths import DEFAULT_WORK_ROOT, WORK_ROOT_ENV, work_subdir


def test_work_subdir_defaults_and_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Resolve /work/<subdir> by default, optional fallback when unset, and override when set."""
    monkeypatch.delenv(WORK_ROOT_ENV, raising=False)
    assert work_subdir("alabama-albme") == Path(DEFAULT_WORK_ROOT) / "alabama-albme"
    assert work_subdir("drug-claims", fallback_dir="/tmp/healthporta_claims") == Path("/tmp/healthporta_claims")

    monkeypatch.setenv(WORK_ROOT_ENV, "/srv/custom-work")
    assert work_subdir("alabama-albme") == Path("/srv/custom-work/alabama-albme")
    assert work_subdir("drug-claims", fallback_dir="/tmp/healthporta_claims") == Path("/srv/custom-work/drug-claims")


@pytest.mark.parametrize("blank_value", ["", "   "])
def test_work_subdir_rejects_blank_work_root(monkeypatch: pytest.MonkeyPatch, blank_value: str) -> None:
    """Reject empty or whitespace-only HLTHPRT_WORK_ROOT values."""
    monkeypatch.setenv(WORK_ROOT_ENV, blank_value)
    with pytest.raises(ValueError, match="work_root_invalid"):
        work_subdir("alabama-albme")
