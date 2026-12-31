# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Authenticated HTTP client for downloading Florida MQA bulk artifacts."""

from __future__ import annotations

import hashlib
import html
import json
from http.cookiejar import CookieJar
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urljoin, urlparse
from urllib.request import HTTPCookieProcessor, Request, build_opener

from .compat import florida_override
from .constants import _FORM_RE, _INPUT_RE, _SETTINGS_RE
from .source_catalog import FloridaSource


class FloridaMQAClient:
    """Authenticate through the portal's Azure B2C flow and fetch bulk artifacts."""

    def __init__(self, base_url: str, email: str, password: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.email = email
        self.password = password
        self.opener = florida_override("build_opener", build_opener)(HTTPCookieProcessor(CookieJar()))

    def _open(self, request: str | Request) -> Any:
        return self.opener.open(request, timeout=120)

    @staticmethod
    def _authentication_contract(
        response: Any,
        body: str,
    ) -> tuple[str, str, str, str, str]:
        """Extract the B2C policy and transaction fields from a login page."""
        match = _SETTINGS_RE.search(body)
        if not match:
            raise RuntimeError("florida_mqa_login_settings_missing")
        settings = json.loads(match.group(1))
        final_url = response.geturl()
        parsed = urlparse(final_url)
        policy_base = final_url.split("/oauth2/", 1)[0]
        policy = str(
            settings.get("policy") or parse_qs(parsed.query).get("p", [""])[0] or policy_base.rsplit("/", 1)[-1]
        )
        transaction = str(settings.get("transId") or settings.get("transactionId") or "")
        csrf = str(settings.get("csrf") or settings.get("csrf_token") or "")
        if not policy or not transaction or not csrf:
            raise RuntimeError("florida_mqa_login_contract_changed")
        return final_url, policy_base, policy, transaction, csrf

    def _complete_authentication_callback(self, confirmed: Any) -> None:
        """Submit the provider-owned callback form and verify its session."""
        confirmed_html = confirmed.read().decode("utf-8", "replace")
        form_match = _FORM_RE.search(confirmed_html)
        if not form_match:
            raise RuntimeError("florida_mqa_login_callback_missing")
        callback_url = urljoin(
            confirmed.geturl(),
            html.unescape(form_match.group(1)),
        )
        callback_fields_by_key = {
            html.unescape(name): html.unescape(field_value)
            for name, field_value in _INPUT_RE.findall(form_match.group(2))
        }
        callback = self._open(
            Request(
                callback_url,
                data=urlencode(callback_fields_by_key).encode(),
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
        )
        callback_body = callback.read().decode("utf-8", "replace")
        if "Sign out" not in callback_body:
            raise RuntimeError("florida_mqa_login_callback_failed")

    def authenticate(self) -> None:
        """Authenticate to the source portal without retaining credential values."""
        response = self._open(f"{self.base_url}/ProfileData")
        body = response.read().decode("utf-8", "replace")
        if "Sign out" in body:
            return
        final_url, policy_base, policy, transaction, csrf = self._authentication_contract(response, body)
        query = urlencode({"tx": transaction, "p": policy})
        login_request = Request(
            f"{policy_base}/SelfAsserted?{query}",
            data=urlencode({"request_type": "RESPONSE", "email": self.email, "password": self.password}).encode(),
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "X-CSRF-TOKEN": csrf,
                "Referer": final_url,
            },
        )
        login_payload = json.loads(self._open(login_request).read().decode("utf-8"))
        if str(login_payload.get("status", "200")) not in {"200", "0"}:
            raise RuntimeError("florida_mqa_login_rejected")
        confirmed = self._open(
            f"{policy_base}/api/CombinedSigninAndSignup/confirmed?"
            + urlencode(
                {
                    "rememberMe": "false",
                    "csrf_token": csrf,
                    "tx": transaction,
                    "p": policy,
                }
            )
        )
        self._complete_authentication_callback(confirmed)

    def download(self, source: FloridaSource, target: Path) -> tuple[str, int]:
        """Download one authenticated source artifact to the import workspace."""
        url = urljoin(self.base_url, source.url)
        target.parent.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256()
        size = 0
        with self._open(url) as response, target.open("wb") as output:
            while chunk := response.read(1024 * 1024):
                output.write(chunk)
                digest.update(chunk)
                size += len(chunk)
        return digest.hexdigest(), size
