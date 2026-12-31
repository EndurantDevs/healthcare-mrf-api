# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Declarative hosting-platform and MRF URL file-type classification."""

from __future__ import annotations

import re
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from process.discovery.compat import discovery_override
from process.discovery.models import _clean_text, _domain, _strip_html_tags
from process.discovery.platform_rules import (
    _POST_CMSTIC_URL_RULES,
    _POST_DIRECT_URL_RULES,
    _PRE_DIRECT_URL_RULES,
    _PlatformRule,
)
from process.ext.utils import is_matching_host, normalized_url_hostname


def _query_mrf_file_name(url: str | None) -> str | None:
    parsed = urlsplit(str(url or ""))
    for key, values in parse_qs(parsed.query).items():
        if key.lower() not in {"file", "filename", "file_name", "name"}:
            continue
        for value in values:
            file_name = _clean_text(value)
            lower = file_name.lower()
            if not lower.endswith((".json", ".json.gz", ".zip", ".7z", ".csv")):
                continue
            if any(
                token in lower.replace("_", "-")
                for token in (
                    "allowed",
                    "in-network",
                    "out-of-network",
                    "negotiated",
                    "rate",
                    "rates",
                    "index",
                    "table-of-contents",
                )
            ):
                return file_name
    return None


def _container_format(url: str | None) -> str | None:
    path = (_query_mrf_file_name(url) or urlsplit(str(url or "")).path).lower()
    if path.endswith(".zip"):
        return "zip"
    if path.endswith(".7z"):
        return "7z"
    if path.endswith((".json.gz", ".gz")):
        return "gzip"
    return None


def _mrf_file_type_from_text(url: str | None, label: str | None = None) -> str | None:
    text = f"{url or ''} {label or ''}".lower().replace("_", "-")
    compact = re.sub(r"[^a-z0-9]+", "", text)
    if "table-of-content" in text:
        return "table-of-contents"
    if (
        "allowed-amount" in text
        or "allowed amount" in text
        or "allowedamount" in compact
        or "out-of-network" in text
        or "out-network" in text
        or "out of network" in text
        or "out network" in text
        or "outofnetwork" in compact
        or "outnetwork" in compact
        or re.search(r"(^|[-/_.])oon([-/_.]|$)", text)
    ):
        return "allowed-amounts"
    if "in-network" in text or "in network" in text or "innetwork" in compact or "negotiated-rate" in text:
        return "in-network"
    if "payer-drug" in text or "prescription-drug" in text or "drug-file" in text:
        return "payer-drug"
    if "table-of-content" in text or "toc" in text or re.search(r"(^|[/_-])index(?:\.json|[/?#]|$)", text):
        return "table-of-contents"
    file_name = Path(urlsplit(str(url or "")).path.lower()).name.replace("_", "-")
    if re.search(r"(^|-)index(?:-[a-z0-9]+)?\.zip$", file_name) and any(
        token in text for token in ("mrf", "machine-readable", "price-transparency", "transparency")
    ):
        return "table-of-contents"
    return None


def _is_static_non_tic_reference(
    *,
    host: str,
    path: str,
    file_name: str,
    text: str,
    compact_text: str,
) -> bool:
    """Return whether path metadata proves a reference is not TiC MRF data."""
    if (
        file_name.endswith(
            (
                ".css",
                ".css.gz",
                ".js",
                ".js.gz",
                ".map",
                ".map.gz",
                ".xls",
                ".xlsx",
                ".xlsm",
                ".xlsb",
            )
        )
        or ".min.js" in file_name
        or ".bundle.js" in file_name
    ):
        return True
    if "fee-schedule" in text or "feeschedule" in compact_text:
        return True
    if any(token in text for token in ("balance-billing", "out-of-network-liability")):
        return True
    if "/acadirectory/" in path:
        return True
    if host in {"dentalexchange.guardiandirect.com", "mydental.guardianlife.com"} and (
        path == "/secure/json/index.json"
    ):
        return True
    if "cms-data-index" in path:
        return True
    if "hospital-price-transparency" in text or "standardcharges" in file_name:
        return True
    if any(
        token in text
        for token in (
            "formulary",
            "provider-data",
            "provider-directory",
            "provider-network",
            "provider-search",
        )
    ):
        return True
    return False


def _is_explicit_tic_index_reference(file_name: str, path: str) -> bool:
    """Return whether a dated MRF index filename is explicitly TiC-shaped."""
    return bool(
        re.match(r"^\d{4}-\d{2}-\d{2}[-_].*[-_]index\.json(?:\.gz)?$", file_name)
        and re.search(r"/(?:mrf|mrfs|toc)/", path)
    )


def _is_tic_table_of_contents_reference(
    url: str | None,
    label: str | None,
    *,
    file_name: str,
    text: str,
) -> bool:
    """Return whether a known table-of-contents reference is TiC data."""
    tic_index_file = bool(
        re.match(r"^\d{4}-\d{2}-\d{2}[-_].*[-_]index\.json(?:\.gz)?$", file_name)
        and any(token in text for token in ("mrf", "price-transparency", "transparency"))
    )
    return bool(
        (_mrf_file_type_from_text(url, label) == "table-of-contents" or tic_index_file)
        and any(
            token in text
            for token in (
                "mrf",
                "machine-readable",
                "price-transparency",
                "transparency",
                "table-of-content",
                "table of content",
            )
        )
    )


def _is_non_tic_plan_reference(file_name: str, text: str) -> bool:
    """Return whether a plan, provider, or drug file lacks TiC markers."""
    return bool(
        re.search(
            r"(^|[-/_.])(?:providers?|plans?|drugs?|rx-plan)(?:[-/_.]|\d|$)",
            file_name,
            flags=re.I,
        )
        and not any(
            token in text
            for token in (
                "allowed",
                "in-network",
                "out-of-network",
                "negotiated",
                "rate",
                "rates",
                "price-transparency",
                "transparency",
                "table-of-contents",
                "toc",
            )
        )
    )


def _is_non_tic_mrf_reference(url: str | None, label: str | None = None) -> bool:
    """Identify references that are clearly unrelated to TiC MRF data."""
    parsed = urlsplit(str(url or ""))
    host = parsed.netloc.lower()
    path = parsed.path.lower().replace("_", "-")
    file_name = Path(path).name
    text = f"{path} {parsed.query.lower()} {label or ''}".lower().replace("_", "-")
    compact_text = re.sub(r"[^a-z0-9]+", "", text)
    if _is_static_non_tic_reference(
        host=host,
        path=path,
        file_name=file_name,
        text=text,
        compact_text=compact_text,
    ):
        return True
    if _is_explicit_tic_index_reference(file_name, path):
        return False
    if _is_tic_table_of_contents_reference(url, label, file_name=file_name, text=text):
        return False
    return _is_non_tic_plan_reference(file_name, text)


def _is_direct_mrf_body_url(url: str | None) -> bool:
    path = urlsplit(str(url or "")).path.lower()
    if not path.endswith((".json", ".json.gz", ".gz", ".zip", ".7z", ".csv")):
        return False
    if re.search(r"(^|[_/-])index\.json(?:\.gz)?$", path):
        return False
    return True


def _is_direct_toc_url(url: str | None) -> bool:
    if _is_non_tic_mrf_reference(url):
        return False
    parsed = urlsplit(str(url or ""))
    host = parsed.netloc.lower()
    path = parsed.path.lower()
    if path.rstrip("/").endswith("/asomrf"):
        return False
    query = parsed.query.lower()
    if host == "d3oz7y1cwsecds.cloudfront.net" and path == "/member-prod/bcbsal":
        return True
    if host in {"www.hmaa.com", "hmaa.com"} and path.endswith("/mrf_hmaa.zip"):
        return True
    if path.endswith((".json", ".json.gz")) and (_mrf_file_type_from_text(url) == "table-of-contents"):
        return True
    if is_matching_host(host, "sapphiremrfhub.com") and "/tocs/" in path:
        return True
    if "name=table-of-contents" in query and "ext=json" in query:
        return True
    if "/toc-json" in path:
        return True
    file_name = Path(path).name.replace("_", "-")
    return "." not in file_name and file_name.endswith(("-index", "-toc")) and "/mrf/" in path


def _mrf_body_file_type_from_text(url: str | None, label: str | None = None) -> str | None:
    if _is_non_tic_mrf_reference(url, label):
        return None
    inferred = _mrf_file_type_from_text(url, label)
    if inferred:
        return inferred
    if not discovery_override("_is_direct_mrf_body_url", _is_direct_mrf_body_url)(url):
        return None
    parsed = urlsplit(str(url or ""))
    path = parsed.path.lower().replace("_", "-")
    file_name = Path(path).name
    if "mrf" in file_name or re.search(r"/(?:mrf|mrfs)(?:/|$)", path):
        return "in-network"
    if any(token in path for token in ("/machine-readable", "/transparency")):
        return "in-network"
    return None


def _mrf_file_type_from_html_section(html_fragment: str | None) -> str | None:
    text = _strip_html_tags(html_fragment or "").lower().replace("_", "-")
    if not text:
        return None
    matches: list[tuple[int, str]] = []
    for file_type, patterns in (
        (
            "allowed-amounts",
            (
                r"\bout[-\s]+of[-\s]+network\b",
                r"\bout[-\s]+of[-\s]+network\s+allowed(?:\s+amounts?)?",
                r"\ballowed\s+amounts?(?:\s+and\s+billed\s+charges)?",
                r"\ballowed[-\s]+amt(?:[-\s]+details)?",
            ),
        ),
        (
            "in-network",
            (
                r"\bin[-\s]+network\b",
                r"\bin[-\s]+network\s+(?:provider\s+)?rates?\b",
                r"\bin[-\s]+network\s+negotiated\b",
                r"\bnegotiated\s+rates?\b",
            ),
        ),
    ):
        for pattern in patterns:
            for match in re.finditer(pattern, text, flags=re.I):
                matches.append((match.start(), file_type))
    if not matches:
        return None
    return max(matches, key=lambda item: item[0])[1]


def _is_cmstic_keyed_toc_url(url: str | None) -> bool:
    parsed = urlsplit(str(url or "").strip())
    host = parsed.netloc.lower()
    if host not in {"www.ibx.com", "ibx.com"}:
        return False
    if not re.match(r"^/transparency-in-coverage/[A-Za-z0-9_-]+/?$", parsed.path):
        return False
    return any(str(value or "").strip() for value in parse_qs(parsed.query).get("key", ()))


def _is_platform_host_match(host: str, rule: _PlatformRule) -> bool:
    has_host_constraints = bool(rule.hosts or rule.matching_hosts or rule.host_suffixes)
    if not has_host_constraints:
        return True
    if host in rule.hosts:
        return True
    if rule.matching_hosts and is_matching_host(host, *rule.matching_hosts):
        return True
    return bool(rule.host_suffixes and host.endswith(rule.host_suffixes))


def _is_platform_path_match(path: str, rule: _PlatformRule) -> bool:
    if rule.path_equals and path not in rule.path_equals:
        return False
    if rule.path_stripped_equals and path.rstrip("/") not in rule.path_stripped_equals:
        return False
    if rule.path_prefixes and not path.startswith(rule.path_prefixes):
        return False
    if rule.path_not_prefixes and path.startswith(rule.path_not_prefixes):
        return False
    if rule.path_suffixes and not path.endswith(rule.path_suffixes):
        return False
    if rule.path_contains_any and not any(token in path for token in rule.path_contains_any):
        return False
    if rule.path_contains_all and not all(token in path for token in rule.path_contains_all):
        return False
    if rule.path_regex and not re.search(rule.path_regex, path):
        return False
    if rule.min_path_segments and len([part for part in path.split("/") if part]) < rule.min_path_segments:
        return False
    return True


def _first_matching_platform(host: str, path: str, rules: tuple[_PlatformRule, ...]) -> str | None:
    for rule in rules:
        if _is_platform_host_match(host, rule) and _is_platform_path_match(path, rule):
            return rule.platform
    return None


def _is_excluded_platform_url(host: str, path: str) -> bool:
    if "/acadirectory/" in path:
        return True
    return (
        host in {"dentalexchange.guardiandirect.com", "mydental.guardianlife.com"} and path == "/secure/json/index.json"
    )


def classify_hosting_platform(url: str | None) -> str | None:
    """Classify a URL into its known hosting-platform resolver."""
    host = _domain(url) or ""
    raw = str(url or "").lower()
    path = urlsplit(str(url or "")).path.lower()
    if _is_excluded_platform_url(host, path):
        return None
    matched = _first_matching_platform(host, path, _PRE_DIRECT_URL_RULES)
    if matched is not None:
        return matched
    if discovery_override("_is_direct_toc_url", _is_direct_toc_url)(raw):
        return "direct_toc"
    if discovery_override("_is_direct_mrf_body_url", _is_direct_mrf_body_url)(raw) and discovery_override(
        "_mrf_body_file_type_from_text", _mrf_body_file_type_from_text
    )(raw):
        return "direct_mrf_body"
    matched = _first_matching_platform(host, path, _POST_DIRECT_URL_RULES)
    if matched is not None:
        return matched
    if discovery_override("_is_cmstic_keyed_toc_url", _is_cmstic_keyed_toc_url)(raw):
        return "cmstic_keyed_toc_redirect"
    matched = _first_matching_platform(host, path, _POST_CMSTIC_URL_RULES)
    if matched is not None:
        return matched
    if "asomrf" in raw:
        return "bcbs_asomrf"
    if is_matching_host(host, "changehealthcare.com"):
        return "change_healthcare"
    if is_matching_host(host, "amazonaws.com") or ".s3." in normalized_url_hostname(host):
        return "s3"
    return "custom" if host else None
