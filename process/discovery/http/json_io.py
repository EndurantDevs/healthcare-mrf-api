# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded response decoding, TiC JSON repair, ZIP parsing, and filtered TOC streaming."""

from __future__ import annotations

import asyncio
import gzip
import io
import json
import zipfile
import zlib
from collections.abc import Iterable
from typing import Any

import aiohttp

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.models import MAX_TOC_BYTES_DEFAULT, _as_int
from process.discovery.platform_classifier import _mrf_file_type_from_text
from process.mrf_toc_spool import IncompleteToc


def _decode_response_body(
    body: bytes,
    *,
    charset: str = "utf-8",
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
) -> str:
    """Bound raw-gzip expansion before constructing decoded text."""
    if len(body) > max_bytes:
        raise IncompleteToc("response exceeds the discovery byte limit")
    if body.startswith(b"\x1f\x8b"):
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(body)) as stream:
                body = stream.read(max_bytes + 1)
        except (EOFError, OSError, zlib.error) as exc:
            raise IncompleteToc("invalid or truncated compressed response") from exc
        if len(body) > max_bytes:
            raise IncompleteToc("decoded response exceeds the discovery byte limit")
    return body.decode(charset or "utf-8", errors="replace")


class _BoundedAsyncReader:
    """Expose an async reader while enforcing the discovery byte limit."""

    def __init__(self, reader: Any, max_bytes: int):
        self._reader = reader
        self._max_bytes = max(1, int(max_bytes))
        self._bytes_read = 0

    async def read(self, size: int = -1) -> bytes:
        """Read one bounded chunk from the wrapped response stream."""
        chunk = await self._reader.read(size)
        self._bytes_read += len(chunk)
        if self._bytes_read > self._max_bytes:
            raise IncompleteToc(f"response exceeds {self._max_bytes} byte discovery limit")
        return chunk


async def _read_query_matching_structures(
    response: aiohttp.ClientResponse,
    *,
    target_queries: Iterable[str],
    max_bytes: int,
) -> list[dict[str, Any]]:
    """Stream one TOC response and retain structures matching the query."""
    import ijson

    if response.status >= 400:
        raise ValueError(f"TOC request failed with HTTP {response.status}")
    content_length = _as_int(response.headers.get("Content-Length"))
    if content_length and content_length > max_bytes:
        raise IncompleteToc(f"response exceeds {max_bytes} byte discovery limit")

    matching_structures: list[dict[str, Any]] = []
    bounded_reader = _BoundedAsyncReader(response.content, max_bytes)
    scanned_structure_count = 0
    is_plan_match = discovery_attr("_is_plan_info_query_match")
    async for structure in ijson.items_async(
        bounded_reader,
        "reporting_structure.item",
        use_float=True,
    ):
        if not isinstance(structure, dict):
            continue
        matching_plans = [
            plan
            for plan in (structure.get("reporting_plans") or [])
            if isinstance(plan, dict) and is_plan_match(plan, target_queries)
        ]
        if matching_plans:
            structure["reporting_plans"] = matching_plans
            matching_structures.append(structure)
        scanned_structure_count += 1
        if scanned_structure_count % 1000 == 0:
            await asyncio.sleep(0)
    return matching_structures


def _query_filtered_toc_document(
    target_metadata: dict[str, Any],
    matching_structures: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build the minimal TOC document consumed by the catalog parser."""
    toc_document_dict = {
        "reporting_entity_name": target_metadata.get("reporting_entity_name"),
        "reporting_entity_type": target_metadata.get("reporting_entity_type"),
        "last_updated_on": target_metadata.get("last_updated_on"),
        "version": target_metadata.get("version"),
        "reporting_structure": matching_structures,
    }
    return {
        metadata_key: metadata_value
        for metadata_key, metadata_value in toc_document_dict.items()
        if metadata_value not in (None, "")
    }


def _is_tic_toc_json_text(text: str) -> bool:
    normalized = str(text or "").lower()
    return (
        '"reporting_structure"' in normalized
        and '"reporting_plans"' in normalized
        and (
            '"in_network_files"' in normalized
            or '"allowed_amount_file"' in normalized
            or '"allowed_amount_files"' in normalized
        )
    )


def _repair_missing_array_object_commas(text: str) -> str:
    # Some payer TOCs are published with adjacent objects in an array but no comma.
    # Keep this intentionally narrow and only apply it to TiC TOC-looking payloads.
    repaired_chunks: list[str] = []
    is_in_string = False
    is_escaped = False
    length = len(text)
    for idx, char in enumerate(text):
        repaired_chunks.append(char)
        if is_in_string and is_escaped:
            is_escaped = False
            continue
        if is_in_string and char == "\\":
            is_escaped = True
            continue
        if is_in_string:
            is_in_string = char != '"'
            continue
        if char == '"':
            is_in_string = True
            continue
        if char != "}":
            continue
        lookahead = idx + 1
        while lookahead < length and text[lookahead].isspace():
            lookahead += 1
        if lookahead < length and text[lookahead] == "{":
            repaired_chunks.append(",")
    return "".join(repaired_chunks)


def _loads_mrf_json_value(text: str) -> Any:
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        if not _is_tic_toc_json_text(text):
            raise
        repaired = _repair_missing_array_object_commas(text)
        if repaired == text:
            raise
        return json.loads(repaired)


def _json_values_from_zip_bytes(
    body: bytes,
    *,
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
) -> list[tuple[str, Any]]:
    json_members: list[tuple[str, Any]] = []
    decoded_bytes = 0
    file_type_from_text = discovery_override("_mrf_file_type_from_text", _mrf_file_type_from_text)
    decode_body = discovery_override("_decode_response_body", _decode_response_body)
    loads_json = discovery_override("_loads_mrf_json_value", _loads_mrf_json_value)
    try:
        with zipfile.ZipFile(io.BytesIO(body)) as archive:
            infos = sorted(
                (info for info in archive.infolist() if not info.is_dir()),
                key=lambda info: (
                    0 if file_type_from_text(info.filename, info.filename) == "table-of-contents" else 1,
                    info.filename,
                ),
            )
            for info in infos:
                name = info.filename
                lower_name = name.lower()
                if not lower_name.endswith((".json", ".json.gz")):
                    continue
                if info.file_size > max_bytes:
                    raise IncompleteToc(f"zip member {name} exceeds {max_bytes} byte discovery limit")
                member_bytes = archive.read(info)
                text = decode_body(member_bytes, max_bytes=max_bytes)
                decoded_bytes += len(text.encode("utf-8"))
                if decoded_bytes > max_bytes:
                    raise IncompleteToc("ZIP JSON members exceed the combined discovery byte limit")
                json_members.append((name, loads_json(text)))
    except zipfile.BadZipFile as exc:
        raise ValueError("response body is not a readable ZIP archive") from exc
    if not json_members:
        raise ValueError("ZIP archive does not contain JSON TOC members")
    return json_members
