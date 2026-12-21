# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Retain versioned publisher shards and load completed captures into the FHIR candidate writer."""

import hashlib
import inspect
import json
import os
import re
import sqlite3
import tempfile
from contextlib import asynccontextmanager, closing, contextmanager, nullcontext
from pathlib import Path

import aiohttp

from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_locator_integration as shared
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json

_MAX_CAPTURE_BYTES = 4 * 1024**3


class ShardCapture:
    """Stage normalized resources and shard checkpoints in one local transaction per file."""

    def __init__(self, database, require):
        self.require = require
        self.db = database
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS metadata (id INTEGER PRIMARY KEY CHECK(id = 1), value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS shard (url TEXT PRIMARY KEY, digest TEXT NOT NULL, scanned INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS resource (
                family TEXT NOT NULL, id TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(family, id)
            );
            CREATE TABLE IF NOT EXISTS completion (id INTEGER PRIMARY KEY CHECK(id = 1), proof TEXT NOT NULL);
        """)

    def bind(self, manifest):
        """Refuse to resume captured rows against changed upstream inputs."""
        serialized = canonical_json(manifest)
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO metadata VALUES (1, ?)", (serialized,))
            actual = self.db.execute("SELECT value FROM metadata WHERE id = 1").fetchone()[0]
            self.require(actual == serialized, "capture_manifest_changed")

    def iter_resources(self):
        """Stream projected resources in stable family and identifier order."""
        for (payload,) in self.db.execute("SELECT payload FROM resource ORDER BY family, id"):
            yield json.loads(payload)


@contextmanager
def retained_capture(source_id, root_run_id, factory, require, *, version, require_retained):
    """Reuse only an existing manifest or complete capture on retry."""
    require(
        re.fullmatch(r"[a-zA-Z0-9._-]{1,128}", str(root_run_id)) and root_run_id not in {".", ".."},
        "capture_root_invalid",
    )
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    root = configured.resolve()
    require(
        configured.is_absolute()
        and root != Path("/")
        and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
        "artifact_root_invalid",
    )
    run_dir = root / source_id / str(root_run_id)
    run_dir.mkdir(parents=True, exist_ok=True, mode=0o750)
    with closing(sqlite3.connect(run_dir / "capture.sqlite")) as database:
        capture = factory(database)
        completed = database.execute("SELECT proof FROM completion WHERE id = 1").fetchone()
        if completed:
            proof = strict_json(completed[0])
            require(
                isinstance(proof, dict) and proof.get("capture_format_version") == version,
                "capture_manifest_changed",
            )
            yield capture, proof
            return
        require(
            not require_retained or database.execute("SELECT 1 FROM metadata WHERE id = 1").fetchone(),
            "retained_capture_required",
        )
        yield capture, None


def session():
    """Fetch anonymous publisher files directly and compare uncompressed byte counts."""
    return aiohttp.ClientSession(
        headers={"Accept-Encoding": "identity"},
        auto_decompress=False,
        timeout=aiohttp.ClientTimeout(total=600, sock_connect=25, sock_read=90),
    )


class _HashedStream:
    def __init__(self, reader, limit, require):
        self.require = require
        self.reader = reader
        self.limit = limit
        self.size = 0
        self.digest = hashlib.sha256()

    async def read(self, size):
        """Read and hash up to the configured response byte limit."""
        block = await self.reader.read(size)
        self.size += len(block)
        self.require(self.size <= self.limit, "publisher_body_exceeds_expected_size")
        self.digest.update(block)
        return block

    async def read_all(self):
        """Collect a bounded response, enforcing the byte limit before appending each block."""
        chunks = []
        while block := await self.read(65536):
            chunks.append(block)
        return b"".join(chunks)


async def body(session, url, limit, require):
    """Read bounded publisher metadata without following redirects."""
    async with session.get(url, allow_redirects=False) as response:
        require(response.status == 200, "metadata_download_failed")
        stream = _HashedStream(response.content, limit, require)
        return await stream.read_all()


async def shard_state(session, urls, require, *, max_bytes=512 * 1024 * 1024):
    """Pin upstream validators and enforce file and publication size limits."""
    state_by_url = {}
    for url in urls:
        async with session.head(url, allow_redirects=False) as response:
            length = response.content_length
            etag = response.headers.get("ETag")
            modified = response.headers.get("Last-Modified")
            require(
                response.status == 200
                and response.content_type == "application/json"
                and isinstance(length, int)
                and 0 < length <= max_bytes
                and (etag or modified),
                "publisher_shard_metadata_invalid",
            )
            state_by_url[url] = [length, etag, modified]
    require(sum(state[0] for state in state_by_url.values()) <= _MAX_CAPTURE_BYTES, "publisher_capture_size_exceeded")
    return state_by_url


@asynccontextmanager
async def open_shard(session, url, state, require):
    """Pin each download to its original length and publisher validators."""
    length, etag, modified = state
    require_headers = {"If-Match": etag} if etag and not etag.startswith("W/") else {}
    if not require_headers and modified:
        require_headers["If-Unmodified-Since"] = modified
    async with session.get(url, headers=require_headers, allow_redirects=False) as response:
        require(
            response.status == 200
            and response.content_type == "application/json"
            and response.content_length in (None, length)
            and not response.headers.get("Content-Encoding")
            and [response.headers.get("ETag"), response.headers.get("Last-Modified")] == [etag, modified],
            "publisher_shard_changed",
        )
        yield _HashedStream(response.content, length, require)


async def capture_shards(
    capture, session, state_by_url, read_shard, progress, cancel_check, *, max_bytes=512 * 1024 * 1024
):
    """Resume only missing files, then recheck the complete set of upstream validators."""
    urls = list(state_by_url)
    committed_urls = {url for (url,) in capture.db.execute("SELECT url FROM shard")}
    for position, url in enumerate(urls, 1):
        await cancel_check()
        if url not in committed_urls:
            await read_shard(url, state_by_url[url])
        if progress is not None:
            event = progress({"phase": "capture_source_shards", "total": len(urls), "done": position})
            if inspect.isawaitable(event):
                await event
    observed = await shard_state(session, urls, capture.require, max_bytes=max_bytes)
    capture.require(observed == state_by_url, "publisher_shard_changed")


async def import_group(capture, directory, source_record, *, run_id, persist, progress_callback, cancel_check):
    """Load a verified direct capture into the isolated candidate in a single transaction."""
    checkpoint = source_record.get("_pagination_checkpoint_context")
    capture.require(
        checkpoint is not None
        and checkpoint.acquisition_root_run_id
        and source_record.get("_endpoint_dataset_id") == checkpoint.dataset_id
        and source_record.get("_resource_hash_contract"),
        "prepared_candidate_required",
    )
    scope = directory.source_proxy.current_run()
    capture.require(
        scope is not None
        and not scope.enabled(source_record)
        and not scope.credentials.get(capture.SOURCE_ID)
        and not directory._credential_spec_for_source(source_record),
        "direct_anonymous_transport_required",
    )
    await cancel_check()
    async with capture.acquire_directory(
        checkpoint.acquisition_root_run_id,
        progress=progress_callback,
        cancel_check=cancel_check,
        require_retained=bool(
            checkpoint.retry_of_run_id and not getattr(checkpoint, "allow_initial_nomi_capture", False)
        ),
    ) as (completed, proof):
        write_scope = (
            source_policy.source_transaction(directory.db)
            if source_policy.is_source_storage_required()
            else nullcontext()
        )
        async with write_scope:
            written = await shared._persist_capture(
                capture,
                directory,
                completed,
                source_record.get("_semantic_projection_as_of"),
                run_id,
                persist,
                cancel_check,
            )
            capture.require(written == proof["resource_counts"], "candidate_counts_changed")
            await cancel_check()
    return shared._capture_results(capture, written, proof)
