# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Compressed vs. uncompressed byte-size guards for raw artifact downloads."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

_FILENAME_QUERY_KEYS = frozenset({"file", "filename", "name", "download"})
_COMPRESSED_MAGIC_PREFIXES: tuple[bytes, ...] = (
    b"\x1f\x8b",  # gzip
    b"PK\x03\x04",  # zip local file header
    b"PK\x05\x06",  # zip empty archive EOCD
    b"PK\x07\x08",  # zip spanned archive
    b"\x28\xb5\x2f\xfd",  # zstd
    b"BZh",  # bzip2
    b"\xfd7zXZ\x00",  # xz
    b"7z\xbc\xaf\x27\x1c",  # 7z
)
COMPRESSED_MAGIC_PEEK_BYTES = max(len(prefix) for prefix in _COMPRESSED_MAGIC_PREFIXES)
_COMPRESSED_URL_SUFFIXES = frozenset({".gz", ".gzip", ".zip", ".bz2", ".xz", ".zst", ".zstd", ".7z"})
_COMPRESSED_CONTENT_TYPES = frozenset(
    {
        "application/gzip",
        "application/x-gzip",
        "application/zip",
        "application/x-zip-compressed",
        "application/x-zip",
        "application/zstd",
        "application/x-bzip2",
        "application/x-xz",
        "application/x-7z-compressed",
    }
)


class _DownloadSizeLimitError(RuntimeError):
    """Raised when a raw download exceeds its configured byte limit."""


class UncompressedDownloadEscalationRequired(RuntimeError):
    """Raised when an uncompressed source exceeds the single-slot cap and needs exclusive fetch slots."""

    def __init__(self, url: str, *, byte_count: int | None = None) -> None:
        self.url = url
        self.byte_count = byte_count
        super().__init__(f"Uncompressed source exceeds single-slot max-bytes guard for {url}")


def is_identity_content_encoding(value: str | None) -> bool:
    """Return True when HTTP Content-Encoding represents an unencoded payload."""

    return (value or "").strip().lower() in {"", "identity"}


def has_compressed_magic(prefix: bytes) -> bool:
    """Return True when leading payload bytes match a known compressed container."""

    return any(prefix.startswith(magic) for magic in _COMPRESSED_MAGIC_PREFIXES)


def is_possible_compressed_magic(prefix: bytes) -> bool:
    """Return True when a short prefix could still become a compressed container magic."""

    if not prefix:
        return True
    return any(prefix.startswith(magic) or magic.startswith(prefix) for magic in _COMPRESSED_MAGIC_PREFIXES)


def has_compressed_url_suffix(url: str) -> bool:
    """Return True when the URL path or filename query parameter indicates compression."""

    parsed_url = urlsplit(str(url or ""))
    candidate_names = [
        value
        for key, value in parse_qsl(parsed_url.query, keep_blank_values=False)
        if key.casefold() in _FILENAME_QUERY_KEYS
    ]
    candidate_names.append(parsed_url.path)
    for artifact_name in candidate_names:
        candidate_path = urlsplit(artifact_name).path or artifact_name
        suffixes = {suffix.lower() for suffix in Path(candidate_path).suffixes}
        if suffixes & _COMPRESSED_URL_SUFFIXES:
            return True
    return False


def has_compressed_metadata(
    url: str,
    *,
    content_encoding: str | None = None,
    content_type: str | None = None,
) -> bool:
    """Return True when URL or HTTP headers indicate a compressed wire payload."""

    if not is_identity_content_encoding(content_encoding):
        return True
    if has_compressed_url_suffix(url):
        return True
    media_type = str(content_type or "").split(";", 1)[0].strip().lower()
    return media_type in _COMPRESSED_CONTENT_TYPES


@dataclass(frozen=True)
class DownloadSizeGuard:
    """Enforce distinct raw byte caps for compressed vs. verified uncompressed payloads."""

    max_bytes: int | None
    uncompressed_max_bytes: int | None = None
    require_exclusive_above_max_bytes: bool = False

    def has_uncompressed_allowance(self) -> bool:
        """Return True when verified uncompressed payloads get a larger cap than max_bytes."""

        return (
            self.max_bytes is not None
            and self.uncompressed_max_bytes is not None
            and self.uncompressed_max_bytes > self.max_bytes
        )

    def clamp(self, cap_bytes: int | None) -> DownloadSizeGuard:
        """Return a guard whose compressed and uncompressed caps never exceed cap_bytes."""

        if cap_bytes is None:
            return self
        clamped_max = cap_bytes if self.max_bytes is None else min(self.max_bytes, cap_bytes)
        clamped_uncompressed = (
            min(self.uncompressed_max_bytes, cap_bytes) if self.uncompressed_max_bytes is not None else None
        )
        return DownloadSizeGuard(
            max_bytes=clamped_max,
            uncompressed_max_bytes=clamped_uncompressed,
            require_exclusive_above_max_bytes=self.require_exclusive_above_max_bytes,
        )

    def curl_max_filesize(self, url: str) -> int | None:
        """Return the upper filesize bound safe to configure on libcurl."""

        if self.max_bytes is None:
            return None
        if self.has_uncompressed_allowance() and not has_compressed_url_suffix(url):
            return self.uncompressed_max_bytes
        return self.max_bytes

    def check_headers(
        self,
        url: str,
        *,
        total_bytes: int | None,
        content_encoding: str | None = None,
        content_type: str | None = None,
    ) -> None:
        """Fail fast on declared lengths that exceed the applicable byte cap."""

        if self.max_bytes is None or total_bytes is None:
            return
        if not self.has_uncompressed_allowance() or has_compressed_metadata(
            url, content_encoding=content_encoding, content_type=content_type
        ):
            if total_bytes > self.max_bytes:
                raise _DownloadSizeLimitError(f"PTG2 max-bytes guard exceeded for {url}")
            return
        assert self.uncompressed_max_bytes is not None
        if total_bytes > self.uncompressed_max_bytes:
            raise _DownloadSizeLimitError(f"PTG2 max-bytes guard exceeded for {url}")

    def check_stream(
        self,
        url: str,
        *,
        byte_count: int,
        total_bytes: int | None,
        magic_prefix: bytes,
        content_encoding: str | None = None,
        content_type: str | None = None,
        is_eof: bool = False,
    ) -> None:
        """Enforce compressed vs. uncompressed byte caps using observed leading bytes."""

        if self.max_bytes is None:
            return
        is_compressed = has_compressed_metadata(
            url, content_encoding=content_encoding, content_type=content_type
        ) or has_compressed_magic(magic_prefix)
        if not self.has_uncompressed_allowance() or is_compressed:
            if (total_bytes is not None and total_bytes > self.max_bytes) or byte_count > self.max_bytes:
                raise _DownloadSizeLimitError(f"PTG2 max-bytes guard exceeded for {url}")
            return
        assert self.uncompressed_max_bytes is not None
        if (
            total_bytes is not None and total_bytes > self.uncompressed_max_bytes
        ) or byte_count > self.uncompressed_max_bytes:
            raise _DownloadSizeLimitError(f"PTG2 max-bytes guard exceeded for {url}")
        if not is_eof and is_possible_compressed_magic(magic_prefix):
            if byte_count > self.max_bytes:
                raise _DownloadSizeLimitError(f"PTG2 max-bytes guard exceeded for {url}")
            return
        if self.require_exclusive_above_max_bytes:
            observed_bytes = total_bytes if total_bytes is not None and total_bytes > self.max_bytes else byte_count
            if observed_bytes > self.max_bytes:
                raise UncompressedDownloadEscalationRequired(url, byte_count=observed_bytes)

    def check_complete_file(
        self,
        url: str,
        path: Path,
        *,
        byte_count: int,
        content_encoding: str | None = None,
        content_type: str | None = None,
    ) -> None:
        """Re-verify leading magic bytes of a completed download against the active cap."""

        if self.max_bytes is None or byte_count <= self.max_bytes:
            return
        with path.open("rb") as artifact_fp:
            magic_prefix = artifact_fp.read(COMPRESSED_MAGIC_PEEK_BYTES)
        self.check_stream(
            url,
            byte_count=byte_count,
            total_bytes=byte_count,
            magic_prefix=magic_prefix,
            content_encoding=content_encoding,
            content_type=content_type,
            is_eof=True,
        )
