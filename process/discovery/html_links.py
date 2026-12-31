# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HTML MRF link extraction, embedded URL discovery, and query-context helpers."""

from __future__ import annotations

import html
import re
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_logger, discovery_override
from process.discovery.models import (
    CrawlTarget,
    _as_int,
    _canonical_or_none,
    _clean_text,
    _dedupe_crawl_targets_by_url,
    _mrf_file_plan_label,
    _plan_info_from_label,
)
from process.discovery.platform_classifier import (
    _container_format,
    _is_direct_mrf_body_url,
    _is_non_tic_mrf_reference,
    _mrf_body_file_type_from_text,
    _mrf_file_type_from_html_section,
    _mrf_file_type_from_text,
    _query_mrf_file_name,
    classify_hosting_platform,
)
from process.ext.utils import is_matching_host

_HTML_ATTR_MRF_REFERENCE_RE = re.compile(
    r"^data-(?:key|[a-z0-9_-]*(?:url|href|file|path|lookup|key)[a-z0-9_-]*)$",
    flags=re.I,
)


class _MRFHtmlLinkParser(HTMLParser):
    def __init__(self, html_text: str):
        super().__init__(convert_charrefs=True)
        self.html_text = html_text or ""
        self.line_offsets = self._compute_line_offsets(self.html_text)
        self.candidates: list[dict[str, Any]] = []
        self._anchor_stack: list[dict[str, Any]] = []
        self.text_parts: list[str] = []

    @staticmethod
    def _compute_line_offsets(text: str) -> list[int]:
        offsets: list[int] = []
        offset = 0
        for line in text.splitlines(keepends=True):
            offsets.append(offset)
            offset += len(line)
        offsets.append(offset)
        return offsets

    def _offset(self) -> int:
        line, column = self.getpos()
        if line <= 0:
            return 0
        if line > len(self.line_offsets):
            return len(self.html_text)
        return min(self.line_offsets[line - 1] + column, len(self.html_text))

    def _tag_end(self, start: int) -> int:
        end = self.html_text.find(">", start)
        if end < 0:
            return start
        return end + 1

    @staticmethod
    def _is_reference_attr(attr: str) -> bool:
        attr = attr.lower()
        return attr == "src" or bool(_HTML_ATTR_MRF_REFERENCE_RE.match(attr))

    def _append_attr_candidates(
        self,
        attrs: list[tuple[str, str | None]],
        *,
        label: str,
        html_start: int,
        html_end: int,
        include_href: bool,
    ) -> None:
        for attr, value in attrs:
            attr = (attr or "").lower()
            if value is None:
                continue
            if attr == "href":
                if not include_href:
                    continue
            elif not self._is_reference_attr(attr):
                continue
            self.candidates.append(
                {
                    "attr": attr,
                    "value": value,
                    "label": label,
                    "html_start": html_start,
                    "html_end": html_end,
                }
            )

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Track table cells and links while parsing an HTML start tag."""
        tag = tag.lower()
        start = self._offset()
        end = self._tag_end(start)
        if tag == "a":
            self._anchor_stack.append({"attrs": attrs, "label_parts": [], "html_start": start})
            return
        self._append_attr_candidates(attrs, label="", html_start=start, html_end=end, include_href=False)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Process self-closing HTML tags that may contain link attributes."""
        start = self._offset()
        end = self._tag_end(start)
        self._append_attr_candidates(
            attrs,
            label="",
            html_start=start,
            html_end=end,
            include_href=tag.lower() == "a",
        )

    def handle_data(self, data: str) -> None:
        """Collect text encountered inside the current table cell."""
        if data:
            self.text_parts.append(data)
        if self._anchor_stack:
            self._anchor_stack[-1]["label_parts"].append(data)

    def handle_endtag(self, tag: str) -> None:
        """Close the active cell or row when an HTML end tag arrives."""
        if tag.lower() != "a" or not self._anchor_stack:
            return
        start = self._offset()
        end = self._tag_end(start)
        anchor = self._anchor_stack.pop()
        label = _clean_text(" ".join(anchor.get("label_parts") or []))
        self._append_attr_candidates(
            anchor.get("attrs") or [],
            label=label,
            html_start=int(anchor.get("html_start") or 0),
            html_end=end,
            include_href=True,
        )


def _html_link_candidates(html_text: str, *, base_url: str) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    parser = _MRFHtmlLinkParser(html_text or "")
    embedded_source = html_text or ""
    try:
        parser.feed(html_text or "")
        parser.close()
        candidates.extend(parser.candidates)
        embedded_source = "\n".join(parser.text_parts)
    except Exception:
        discovery_logger().debug("failed to parse HTML links with HTMLParser", exc_info=True)
    for url in discovery_attr("_embedded_mrf_urls")(embedded_source, base_url=base_url):
        candidates.append({"attr": "text", "value": url, "label": Path(urlsplit(url).path).name})
    if embedded_source != (html_text or ""):
        for url in discovery_attr("_embedded_mrf_urls")(html_text or "", base_url=base_url):
            label = Path(urlsplit(url).path).name
            if not (_is_html_mrf_toc_url(url, label) or _is_html_mrf_body_reference(url, label)):
                continue
            candidates.append({"attr": "text", "value": url, "label": label})
    normalized_candidates: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str]] = set()
    for link_candidate in candidates:
        raw = html.unescape(str(link_candidate.get("value") or "")).strip()
        if not raw or raw.lower().startswith(("javascript:", "mailto:", "tel:", "#")):
            continue
        url = urljoin(base_url, raw)
        key = (str(link_candidate.get("attr") or "").lower(), _canonical_or_none(url) or url)
        if key in seen_keys:
            continue
        seen_keys.add(key)
        label = link_candidate.get("label") or Path(urlsplit(url).path).name
        if key[0] != "href" and _clean_text(label).lower() in {
            "download",
            "view",
            "open",
            "file",
            "here",
        }:
            label = Path(urlsplit(url).path).name
        candidate_by_field = {
            "attr": key[0],
            "url": url,
            "label": label,
        }
        if isinstance(link_candidate.get("html_start"), int):
            candidate_by_field["html_start"] = link_candidate.get("html_start")
        if isinstance(link_candidate.get("html_end"), int):
            candidate_by_field["html_end"] = link_candidate.get("html_end")
        normalized_candidates.append(candidate_by_field)
    return normalized_candidates


class _MidlandsChoiceMrfParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.rows: list[list[dict[str, str]]] = []
        self._current_row: list[dict[str, str]] | None = None
        self._current_cell: dict[str, Any] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Open cells and capture links from a Midlands Choice table."""
        tag = tag.lower()
        if tag == "tr":
            self._current_row = []
            return
        if tag in {"td", "th"} and self._current_row is not None:
            self._current_cell = {"text_parts": [], "href": ""}
            return
        if tag == "a" and self._current_cell is not None:
            attrs_by_name = {name.lower(): value for name, value in attrs if name}
            href = str(attrs_by_name.get("href") or "").strip()
            if href:
                self._current_cell["href"] = href

    def handle_data(self, data: str) -> None:
        """Append cell text while parsing the Midlands Choice table."""
        if self._current_cell is not None and data:
            self._current_cell["text_parts"].append(data)

    def handle_endtag(self, tag: str) -> None:
        """Finalize cells and rows from Midlands Choice table end tags."""
        tag = tag.lower()
        if tag in {"td", "th"} and self._current_row is not None and self._current_cell:
            self._current_row.append(
                {
                    "text": _clean_text(" ".join(self._current_cell["text_parts"])),
                    "href": str(self._current_cell.get("href") or "").strip(),
                }
            )
            self._current_cell = None
            return
        if tag == "tr" and self._current_row is not None:
            if self._current_row:
                self.rows.append(self._current_row)
            self._current_row = None
            self._current_cell = None


def _parse_midlandschoice_mrf_rows(html_text: str, *, base_url: str) -> list[dict[str, str]]:
    parser = _MidlandsChoiceMrfParser()
    parser.feed(html_text or "")
    parser.close()
    file_rows: list[dict[str, str]] = []
    for cells in parser.rows:
        if len(cells) < 5:
            continue
        network_code = _clean_text(cells[0].get("text"))
        network_name = _clean_text(cells[1].get("text"))
        file_name = _clean_text(cells[2].get("text"))
        file_type = _clean_text(cells[3].get("text"))
        href = _clean_text(cells[4].get("href"))
        if not href:
            href = next((_clean_text(cell.get("href")) for cell in cells if cell.get("href")), "")
        if not href or network_code.lower() == "network":
            continue
        file_url = urljoin(base_url, href)
        target_file_type = _mrf_body_file_type_from_text(file_url, file_type or file_name) or discovery_attr(
            "_metadata_text_file_type"
        )(file_type)
        if target_file_type not in {"in-network", "allowed-amounts"}:
            continue
        file_rows.append(
            {
                "network_code": network_code,
                "network_name": network_name,
                "file_name": file_name,
                "file_type": file_type,
                "target_file_type": target_file_type,
                "url": file_url,
            }
        )
    return file_rows


async def _resolve_midlandschoice_mrf(
    source_row_dict: dict[str, Any],
    url: str,
    resolver: dict[str, Any],
    session: aiohttp.ClientSession,
) -> list[CrawlTarget]:
    html_text = await discovery_attr("_fetch_text")(
        url,
        max_bytes=int(resolver.get("max_bytes") or 5 * 1024 * 1024),
        session=session,
    )
    crawl_targets: list[CrawlTarget] = []
    resolver_type = str(resolver.get("type") or "midlandschoice_mrf")
    for file_row in _parse_midlandschoice_mrf_rows(html_text, base_url=url):
        label = file_row.get("network_name") or file_row.get("file_name") or file_row["network_code"]
        crawl_targets.append(
            CrawlTarget(
                source=source_row_dict,
                url=file_row["url"],
                label=label,
                resolved_from_url=url,
                metadata={
                    "resolver": resolver_type,
                    "target_kind": "file_reference",
                    "target_file_type": file_row["target_file_type"],
                    "container_format": _container_format(file_row["url"]),
                    "network_code": file_row["network_code"],
                    "network_name": file_row.get("network_name"),
                    "file_name": file_row.get("file_name"),
                    "midlandschoice_file_type": file_row.get("file_type"),
                    "reporting_entity_name": source_row_dict.get("display_name") or "Midlands Choice",
                    "reporting_entity_type": "third_party_administrator",
                    "plan_info": _plan_info_from_label(
                        label,
                        plan_id=file_row["network_code"],
                        plan_id_type="network_code",
                    ),
                },
            )
        )
    crawl_targets = _dedupe_crawl_targets_by_url(crawl_targets)
    max_targets = _as_int(resolver.get("max_targets"))
    if max_targets and max_targets > 0:
        crawl_targets = crawl_targets[:max_targets]
    if not crawl_targets:
        raise ValueError(f"no Midlands Choice MRF download rows found for {url}")
    return crawl_targets


def _embedded_http_urls(value: str | None) -> list[str]:
    """Extract bare URLs from HTML, including JSON/JS escaped URL strings."""

    text = _decode_embedded_url_text(value)
    urls: list[str] = []
    seen_urls: set[str] = set()
    for match in re.finditer(r"https?://[^\s\"'<>]+", text, flags=re.I):
        url = match.group(0).rstrip("\\,.;)")
        while url.endswith(("]", "}")) and (url.count("[") < url.count("]") or url.count("{") < url.count("}")):
            url = url[:-1]
        if not url:
            continue
        key = _canonical_or_none(url) or url
        if key in seen_urls:
            continue
        seen_urls.add(key)
        urls.append(url)
    return urls


def _decode_embedded_url_text(value: str | None) -> str:
    text = html.unescape(str(value or ""))
    url_replacement_by_escape = {
        "\\/": "/",
        "\\u002f": "/",
        "\\u002F": "/",
        "\\x2f": "/",
        "\\x2F": "/",
        "\\u003a": ":",
        "\\u003A": ":",
        "\\x3a": ":",
        "\\x3A": ":",
        "\\u0026": "&",
        "\\u0026amp;": "&",
        "\\u003c": "<",
        "\\u003C": "<",
        "\\x3c": "<",
        "\\x3C": "<",
        "\\u003e": ">",
        "\\u003E": ">",
        "\\x3e": ">",
        "\\x3E": ">",
    }
    for old, new in url_replacement_by_escape.items():
        text = text.replace(old, new)
    return text


def _is_html_json_mrf_toc(path: str, text: str) -> bool:
    """Classify a JSON-shaped HTML reference as an MRF TOC."""
    file_name = Path(path).name.replace("_", "-")
    if re.search(r"(^|-)index(?:-[a-z0-9]+)?\.json(?:\.gz)?$", file_name) and any(
        token in text
        for token in (
            "mrf",
            "machine-readable",
            "price-transparency",
            "transparency",
            "table-of-content",
            "table of content",
            "table-of-contents",
            "table of contents",
        )
    ):
        return True
    return any(
        token in text
        for token in (
            "index.json",
            "index.json.gz",
            "toc",
            "table-of-content",
            "table of content",
            "table-of-contents",
            "table of contents",
        )
    )


def _is_extensionless_html_mrf_toc(path: str, text: str) -> bool:
    """Classify an extensionless HTML reference as an MRF TOC."""
    file_name = Path(path).name.replace("_", "-")
    if "." in file_name or not file_name.endswith(("-index", "-toc")):
        return False
    return any(
        token in text
        for token in (
            "/mrf/",
            "mrf",
            "machine-readable",
            "transparency",
            "table-of-contents",
            "table of contents",
        )
    )


def _is_html_mrf_toc_url(url: str | None, label: str | None = None) -> bool:
    """Classify whether a URL or label refers to an MRF table of contents."""
    parsed = urlsplit(str(url or ""))
    host = parsed.netloc.lower()
    path = parsed.path.lower()
    if path.rstrip("/").endswith("/asomrf"):
        return False
    query = parsed.query.lower()
    text = f"{path} {query} {label or ''}".lower().replace("_", "-")
    if _is_non_tic_mrf_reference(url, label):
        return False
    has_provider_only_text = any(token in text for token in ("formulary", "provider-data", "provider ")) and not any(
        token in text
        for token in (
            "allowed",
            "in-network",
            "in network",
            "rate",
            "rates",
            "toc",
            "table-of-contents",
            "table of contents",
        )
    )
    if has_provider_only_text:
        return False
    if host == "d3oz7y1cwsecds.cloudfront.net" and path == "/member-prod/bcbsal":
        return True
    if path.endswith((".json", ".json.gz")):
        return _is_html_json_mrf_toc(path, text)
    if is_matching_host(host, "sapphiremrfhub.com") and "/tocs/" in path:
        return True
    if "name=table-of-contents" in query and "ext=json" in query:
        return True
    if any(token in text for token in ("/toc-json", "table-of-contents.json")):
        return True
    if "mrf" in path and "toc" in text and any(token in text for token in ("index", "table-of-contents")):
        return True
    return _is_extensionless_html_mrf_toc(path, text)


def _is_extensionless_html_mrf_body_text(
    text: str,
    inferred_file_type: str | None,
) -> bool:
    """Return whether extensionless text carries a recognizable MRF body."""
    has_body_context = inferred_file_type in {
        "in-network",
        "allowed-amounts",
    } and (
        re.search(r"(?:^|[-/])20\d{2}[-/]\d{2}[-/]\d{2}(?:[-/]|$)", text)
        or any(token in text for token in ("large-group", "small-group", "individual-and-family"))
    )
    has_mrf_context = has_body_context or any(
        token in text
        for token in (
            "getmachinereadablefile",
            "machine-readable",
            "mrf",
            "transparency",
        )
    )
    has_rate_context = any(
        token in text
        for token in (
            "allowed",
            "in-network",
            "in network",
            "negotiated",
            "out-of-network",
            "out of network",
            "rate",
            "rates",
        )
    )
    return bool(has_mrf_context and has_rate_context)


def _is_html_mrf_body_reference(url: str | None, label: str | None = None) -> bool:
    """Classify whether a URL or label refers to an MRF body file."""
    query_file_name = _query_mrf_file_name(url)
    direct_body = _is_direct_mrf_body_url(url) or bool(query_file_name)
    parsed = urlsplit(str(url or ""))
    host = parsed.netloc.lower()
    path = parsed.path.lower()
    if path.rstrip("/").endswith("/asomrf"):
        return False
    if host == "github.com" and path.startswith("/cmsgov/price-transparency-guide"):
        return False
    if _is_non_tic_mrf_reference(url, label):
        return False
    if path.endswith("/") and not query_file_name:
        return False
    text = f"{path} {label or ''} {query_file_name or ''}".lower().replace("_", "-")
    inferred_file_type = _mrf_file_type_from_text(url, label)
    if not direct_body and (
        "." in Path(path).name or not _is_extensionless_html_mrf_body_text(text, inferred_file_type)
    ):
        return False
    if any(token in text for token in ("formulary", "provider-data", "provider ")):
        return False
    if direct_body and _mrf_file_type_from_text(url, label) == "table-of-contents":
        return True
    return any(
        token in text
        for token in (
            "allowed",
            "in-network",
            "in network",
            "innetwork",
            "negotiated",
            "rate",
            "rates",
            "table-of-contents",
            "table of contents",
            "mrf",
            "machine-readable",
            "transparency",
        )
    )


def _html_mrf_frame_urls(html_text: str, *, base_url: str) -> list[str]:
    urls: list[str] = []
    seen_urls: set[str] = set()
    base_key = _canonical_or_none(base_url) or base_url
    for match in re.finditer(r"<iframe\b(?P<attrs>[^>]*)>", html_text or "", flags=re.I | re.S):
        attrs = match.group("attrs") or ""
        src_match = re.search(
            r"""src\s*=\s*(?P<quote>["'])(?P<value>.*?)(?P=quote)""",
            attrs,
            flags=re.I | re.S,
        )
        if not src_match:
            continue
        raw_src = html.unescape(src_match.group("value") or "").strip()
        if not raw_src or raw_src.lower().startswith(("javascript:", "mailto:", "#")):
            continue
        url = urljoin(base_url, raw_src)
        parsed = urlsplit(url)
        path = parsed.path.lower()
        text = f"{path} {parsed.query}".replace("_", "-")
        if not any(token in text for token in ("mrf", "machine-readable", "transparency", "tic")):
            continue
        key = _canonical_or_none(url) or url
        if key == base_key or key in seen_urls:
            continue
        seen_urls.add(key)
        urls.append(url)
    return urls


def _is_html_label_fileish(label: str | None, path: str) -> bool:
    text = _clean_text(label)
    if not text:
        return True
    if text.lower() in {"here", "download", "file", "mrf", "mrf file", "json"}:
        return True
    if "..>" in text or "..." in text:
        return True
    if re.search(r"\.(?:json|gz|zip|7z|csv)\b", text, flags=re.I):
        return True
    return bool(re.match(r"^\d{4}-\d{2}-\d{2}[_-]", text))


def _is_html_label_planish(label: str | None) -> bool:
    text = _clean_text(label)
    if not text:
        return False
    normalized = re.sub(r"[^a-z0-9]+", " ", text.lower()).strip()
    normalized = re.sub(r"\s+(json|zip|file)$", "", normalized).strip()
    if normalized in {
        "allowed amount",
        "allowed amounts",
        "download",
        "file",
        "in network",
        "in network rates",
        "mrf",
        "mrf file",
        "table of contents",
        "toc",
    }:
        return False
    return bool(re.search(r"[a-z]", normalized))


def _mrf_type_from_html_link_context(html_text: str, html_start: int | None, html_end: int | None) -> str | None:
    if not isinstance(html_start, int) or not isinstance(html_end, int):
        return None
    after = html_text[html_end : html_end + 700]
    after = re.split(
        r"<a\b|</(?:tr|li|div|section|article)\b",
        after,
        maxsplit=1,
        flags=re.I,
    )[0]
    return _mrf_file_type_from_html_section(after)


_mrf_file_type_from_html_link_context = _mrf_type_from_html_link_context


def _html_mrf_target_identity(
    url: str,
    label: str,
    *,
    html_text: str,
    html_start: int | None,
    html_end: int | None,
    section_file_type: str | None,
) -> tuple[str, str, str, str] | None:
    """Classify one HTML link as a supported MRF target."""
    path = urlsplit(url).path.lower()
    label_or_path = f"{path} {label}".lower()
    query_file_name = _query_mrf_file_name(url)
    direct_body = _is_direct_mrf_body_url(url) or bool(query_file_name)
    link_file_type = _mrf_file_type_from_html_link_context(
        html_text,
        html_start,
        html_end,
    )
    if path.endswith(".txt") and any(
        token in label_or_path for token in ("meta", "mrf", "machine-readable", "transparency")
    ):
        return "metadata_text", "metadata-index", "html_metadata_text", label
    if _is_html_mrf_toc_url(url, label):
        return "toc_json", "table-of-contents", "html_mrf_link", label
    is_body_reference = _is_html_mrf_body_reference(url, label) or (
        direct_body and (link_file_type or section_file_type) and not _is_non_tic_mrf_reference(url, label)
    )
    if not is_body_reference:
        return None
    target_file_type = _mrf_body_file_type_from_text(url, label) or (
        (link_file_type or section_file_type) if direct_body else None
    )
    if not target_file_type:
        return None
    inferred_label = _mrf_file_plan_label(path)
    if _is_direct_mrf_body_url(url) and inferred_label and _is_html_label_fileish(label, path):
        label = inferred_label
    return "file_reference", target_file_type, "html_file_reference", label


def _parsed_html_mrf_link(
    candidate: dict[str, Any],
    *,
    html_text: str,
    section_file_type: str | None,
) -> tuple[tuple[str, str], dict[str, Any]] | None:
    """Normalize one candidate HTML link into its deduplication key and row."""
    url = str(candidate["url"])
    path = urlsplit(url).path.lower()
    label = _clean_text(candidate.get("label")) or Path(urlsplit(url).path).name or "MRF file"
    html_start = candidate.get("html_start")
    html_end = candidate.get("html_end")
    target_identity = _html_mrf_target_identity(
        url,
        label,
        html_text=html_text,
        html_start=html_start if isinstance(html_start, int) else None,
        html_end=html_end if isinstance(html_end, int) else None,
        section_file_type=section_file_type,
    )
    if target_identity is None:
        return None
    target_kind, target_file_type, resolver, label = target_identity
    parsed_link_dict = {
        "url": url,
        "label": label,
        "resolver": resolver,
        "target_kind": target_kind,
        "target_file_type": target_file_type,
        "container_format": _container_format(url),
        "html_attr": str(candidate.get("attr") or ""),
    }
    if target_kind == "file_reference" and (
        _is_html_label_fileish(candidate.get("label"), path)
        or (target_file_type == "in-network" and _is_html_label_planish(label))
    ):
        parsed_link_dict["plan_info"] = _plan_info_from_label(label)
    return (target_kind, _canonical_or_none(url) or url), parsed_link_dict


def _parse_html_mrf_links(html_text: str, *, base_url: str) -> list[dict[str, Any]]:
    """Extract normalized MRF links and file types from HTML."""
    links_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    section_file_type: str | None = None
    last_html_position = 0
    link_candidates = discovery_override("_html_link_candidates", _html_link_candidates)
    for candidate in link_candidates(html_text, base_url=base_url):
        html_start = candidate.get("html_start")
        if isinstance(html_start, int):
            section = _mrf_file_type_from_html_section(html_text[last_html_position:html_start])
            if section:
                section_file_type = section
            html_end = candidate.get("html_end")
            if isinstance(html_end, int):
                last_html_position = max(last_html_position, html_end)
        parsed_link = _parsed_html_mrf_link(
            candidate,
            html_text=html_text,
            section_file_type=section_file_type,
        )
        if parsed_link is None:
            continue
        key, parsed_link_dict = parsed_link
        existing = links_by_key.get(key)
        if existing is None or (existing.get("html_attr") == "text" and parsed_link_dict.get("html_attr") != "text"):
            links_by_key[key] = parsed_link_dict
    return list(links_by_key.values())


def _crawl_targets_from_html_mrf_links(
    source_record: dict[str, Any],
    html_text: str,
    *,
    base_url: str,
    resolver: str,
    target_max_bytes: int | None = None,
) -> list[CrawlTarget]:
    crawl_targets: list[CrawlTarget] = []
    for parsed_target in discovery_override("_parse_html_mrf_links", _parse_html_mrf_links)(
        html_text, base_url=base_url
    ):
        metadata = {
            "resolver": parsed_target.get("resolver") or resolver,
            "target_kind": parsed_target.get("target_kind"),
            "target_file_type": parsed_target.get("target_file_type"),
            "container_format": parsed_target.get("container_format"),
            "html_attr": parsed_target.get("html_attr"),
            "plan_info": parsed_target.get("plan_info"),
            "target_max_bytes": (target_max_bytes if parsed_target.get("target_kind") == "toc_json" else None),
        }
        crawl_targets.append(
            CrawlTarget(
                source=source_record,
                url=str(parsed_target["url"]),
                label=str(parsed_target.get("label") or source_record.get("display_name") or ""),
                resolved_from_url=base_url,
                metadata={
                    metadata_key: metadata_value
                    for metadata_key, metadata_value in metadata.items()
                    if metadata_value not in (None, "", [])
                },
            )
        )
    return crawl_targets


def _embedded_mrf_host_urls(raw_html_text: str | None) -> list[str]:
    text = html.unescape(str(raw_html_text or ""))
    host_patterns = (
        r"(?P<host>[a-z0-9.-]+\.sapphiremrfhub\.com)(?P<path>/[^\s\"'<>)]*)?",
        r"(?P<host>mrf\.healthcarebluebook\.com)(?P<path>/[A-Za-z0-9_.~%/-]+)?",
        r"(?P<host>mrf\.healthgram\.com)(?P<path>/[A-Za-z0-9_.~%/-]+)?",
        r"(?P<host>[a-z0-9.-]+\.mrf\.payercompass\.com)(?P<path>/[A-Za-z0-9_.~%/-]+)?",
        r"(?P<host>mrfsearch\.meritain\.com)(?P<path>/[A-Za-z0-9_.~%/-]+)?",
        r"(?P<host>transparency-in-coverage\.uhc\.com)(?P<path>/[A-Za-z0-9_.~%/-]+)?",
        r"(?P<host>(?:www\.)?cigna\.com)(?P<path>/[A-Za-z0-9_.~%/?=&:#-]*(?:machine-readable|static/mrf)[A-Za-z0-9_.~%/?=&:#-]*)",
        r"(?P<host>(?:www\.)?(?:ibx|amerihealth|amerihealthnj)\.com)(?P<path>/cmstic[A-Za-z0-9_.~%/?=&:#-]*)",
        r"(?P<host>(?:www\.)?health1\.[a-z0-9.-]+)(?P<path>/[A-Za-z0-9_.~%/?=&:#-]+)?",
        r"(?P<host>[a-z0-9.-]+\.healthsparq\.com)(?P<path>/[A-Za-z0-9_.~%/?=&:#-]+)?",
        r"(?P<host>(?:www\.)?mymedicalshopper\.com)(?P<path>/(?:mrf-search|mrf)/[A-Za-z0-9_.~%/-]+)",
        r"(?P<host>www\.asrhealthbenefits\.com)(?P<path>/(?:mrf|MRF|umbraco/surface/mrfdownload|home/umbraco/surface/mrfdownload)[A-Za-z0-9_.~%/?=&-]*)",
        r"(?P<host>price-transparency\.webtpa\.com)(?P<path>/[A-Za-z0-9_.~%/?=&:#-]*)?",
    )
    urls: list[str] = []
    seen_urls: set[str] = set()
    for pattern in host_patterns:
        for match in re.finditer(pattern, text, flags=re.I):
            host = str(match.group("host") or "").rstrip(".").lower()
            path = str(match.groupdict().get("path") or "/").rstrip(".,;")
            url = f"https://{host}{path or '/'}"
            canonical_url_key = _canonical_or_none(url) or url
            if canonical_url_key in seen_urls:
                continue
            seen_urls.add(canonical_url_key)
            urls.append(url)
    return urls


def _delegated_mrf_source_urls_from_html(html_text: str, *, base_url: str) -> list[str]:
    urls: list[str] = []
    seen_urls: set[str] = set()
    link_candidates = discovery_override("_html_link_candidates", _html_link_candidates)
    candidates = [str(item.get("url") or "") for item in link_candidates(html_text, base_url=base_url)]
    candidates.extend(_embedded_mrf_host_urls(html_text))
    source_key = _canonical_or_none(base_url) or base_url
    for url in candidates:
        key = _canonical_or_none(url) or url
        if not url or key == source_key or key in seen_urls:
            continue
        platform = discovery_override("classify_hosting_platform", classify_hosting_platform)(url)
        if not platform or platform in {
            "custom",
            "s3",
            "change_healthcare",
            "github_repo_mrf",
            "html_delegated_mrf_links",
        }:
            continue
        if not discovery_attr("_platform_resolver_config")(platform):
            continue
        seen_urls.add(key)
        urls.append(url)
    return urls


def _hcsc_asomrf_urls_from_html(html_text: str, *, base_url: str) -> list[str]:
    urls: list[str] = []
    seen_urls: set[str] = set()
    link_candidates = discovery_override("_html_link_candidates", _html_link_candidates)
    for candidate in link_candidates(html_text, base_url=base_url):
        url = str(candidate.get("url") or "")
        if "/asomrf" not in urlsplit(url).path.lower():
            continue
        key = _canonical_or_none(url) or url
        if key in seen_urls:
            continue
        seen_urls.add(key)
        urls.append(url)
    return urls


def _point32_directory_urls_from_html(html_text: str, *, base_url: str) -> list[str]:
    urls: list[str] = []
    seen_urls: set[str] = set()
    link_candidates = discovery_override("_html_link_candidates", _html_link_candidates)
    candidates = [str(item.get("url") or "") for item in link_candidates(html_text, base_url=base_url)]
    candidates.extend(_embedded_http_urls(html_text))
    for url in candidates:
        parsed = urlsplit(url)
        host = parsed.netloc.lower()
        if not host.endswith(".web.core.windows.net"):
            continue
        if "mrf" not in host and "mrf" not in parsed.path.lower():
            continue
        key = _canonical_or_none(url) or url
        if key in seen_urls:
            continue
        seen_urls.add(key)
        urls.append(url)
    return urls
