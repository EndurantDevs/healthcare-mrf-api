import importlib
import os
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from process.ext import archive as archive_mod
from process.ext.archive import unzip, unzip_plan_csv


def test_importing_archive_preserves_event_loop_policy():
    clean_env_by_name = {key: value for key, value in os.environ.items() if key != "ASYNC_UNZIP_NO_UVLOOP"}
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import asyncio, os, process.ext.archive; "
                "assert getattr(asyncio.events, '_event_loop_policy', None) is None; "
                "assert 'ASYNC_UNZIP_NO_UVLOOP' not in os.environ"
            ),
        ],
        cwd=str(Path(__file__).resolve().parents[1]),
        env=clean_env_by_name,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.asyncio
@pytest.mark.parametrize("without_extension", [False, True])
async def test_unzip_extracts_archive(tmp_path, monkeypatch, without_extension):
    monkeypatch.delenv("ASYNC_UNZIP_ENGINE", raising=False)
    unzipper = importlib.import_module("async_unzip.unzipper")
    if without_extension:
        monkeypatch.setattr(unzipper, "_rs", None)
    expected = "rust" if unzipper._rs is not None else "async"
    assert unzipper._resolve_engine(None) == expected

    archive_path = tmp_path / "source.zip"
    target_dir = tmp_path / "target"

    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("nested/file.txt", "ok")
        archive.writestr("nested/deflated.txt", "compressed " * 200, compress_type=zipfile.ZIP_DEFLATED)

    await unzip(str(archive_path), str(target_dir))

    assert (target_dir / "nested" / "file.txt").read_text() == "ok"
    assert (target_dir / "nested" / "deflated.txt").read_text() == "compressed " * 200


@pytest.mark.asyncio
async def test_unzip_creates_empty_destination_for_empty_archive(tmp_path):
    archive_path = tmp_path / "empty.zip"
    target_dir = tmp_path / "empty_target"

    with zipfile.ZipFile(archive_path, "w") as archive:
        assert archive.namelist() == []

    await unzip(str(archive_path), str(target_dir))

    assert target_dir.is_dir()
    assert list(target_dir.iterdir()) == []


@pytest.mark.asyncio
async def test_unzip_forwards_supported_kwargs_and_ignores_unknown(tmp_path, monkeypatch):
    captured_calls = []

    async def fake_async_unzip(zip_path, **kwargs):
        captured_calls.append((zip_path, kwargs))
        return []

    monkeypatch.setattr(archive_mod, "_async_unzip", fake_async_unzip)
    target_dir = tmp_path / "out"

    archive_path = tmp_path / "input.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("a.txt", "a")
    await unzip(str(archive_path), str(target_dir), buffer_size=10 * 1024 * 1024, max_workers=6, legacy_flag=True)

    assert captured_calls == [
        (
            str(archive_path),
            {
                "path": str(target_dir.resolve()),
                "buffer_size": 10 * 1024 * 1024,
                "max_workers": 6,
            },
        )
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("extract", [unzip, unzip_plan_csv])
async def test_unzip_rejects_unsafe_member(tmp_path, extract):
    archive_path = tmp_path / "unsafe.zip"
    target_dir = tmp_path / "target"

    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("Plans.csv", "plan")
        archive.writestr("../outside.txt", "no")

    with pytest.raises(ValueError, match="Unsafe zip member path"):
        await extract(str(archive_path), str(target_dir))

    assert not (tmp_path / "outside.txt").exists()
    assert not (target_dir / "Plans.csv").exists()


@pytest.mark.asyncio
async def test_unzip_falls_back_safely_for_bzip2_members(tmp_path):
    archive_path = tmp_path / "bzip2.zip"
    target_dir = tmp_path / "target"

    with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_BZIP2) as archive:
        archive.writestr("nested/data.txt", "bzip2-ok")

    await unzip(str(archive_path), str(target_dir))

    assert (target_dir / "nested" / "data.txt").read_text() == "bzip2-ok"


@pytest.mark.asyncio
@pytest.mark.parametrize("options", [{"max_entries": 5}, {"files": ["nested/data.txt"]}, {"regex_files": ["data"]}])
async def test_unzip_does_not_bypass_restrictions_on_bzip2_fallback(tmp_path, options):
    archive_path = tmp_path / "bzip2_limited.zip"
    target_dir = tmp_path / "target"

    with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_BZIP2) as archive:
        archive.writestr("nested/data.txt", "bzip2-ok")

    with pytest.raises(NotImplementedError, match="Unsupported compression method"):
        await unzip(str(archive_path), str(target_dir), **options)
    assert not (target_dir / "nested/data.txt").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("compression", [zipfile.ZIP_DEFLATED, zipfile.ZIP_BZIP2])
async def test_plan_reader_only_extracts_its_unique_visible_csv(tmp_path, compression):
    archive_path = tmp_path / "state.zip"
    output = tmp_path / "out"
    with zipfile.ZipFile(archive_path, "w", compression=compression) as archive:
        archive.writestr("Benefits.csv", "unused")
        archive.writestr(".HiddenPlans.csv", "hidden")
        archive.writestr("StatePlans.csv", "used")
    await unzip_plan_csv(str(archive_path), str(output), state=True)
    assert [path.name for path in output.iterdir()] == ["StatePlans.csv"]
    assert (output / "StatePlans.csv").read_text() == "used"


@pytest.mark.asyncio
@pytest.mark.parametrize("second_name", ["BPlans.csv", "aplans.csv", "./BPlans.csv"])
async def test_ambiguous_plan_archive_retains_original_files(tmp_path, second_name):
    archive_path = tmp_path / "state.zip"
    output = tmp_path / "out"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("APlans.csv", "first")
        archive.writestr(second_name, "second")
        archive.writestr("Rates.csv", "rates")
    await unzip_plan_csv(str(archive_path), str(output), state=True)
    assert (output / "Rates.csv").read_text() == "rates"
    assert (output / second_name).read_text() == "second"
