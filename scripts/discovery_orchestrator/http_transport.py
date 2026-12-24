"""Loopback-only HTTP transport firewall for ecology-discovery-promax.

This is the sole module under scripts/ permitted to import urllib.
All outbound connections are strictly pinned to http://127.0.0.1 with
environment proxies disabled and HTTP redirects rejected.
"""

from __future__ import annotations

import http.client
import urllib.error
import urllib.parse
import urllib.request


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Reject all HTTP 3xx redirects so a loopback port cannot redirect off-host."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: object,
        code: int,
        msg: str,
        headers: object,
        newurl: str,
    ) -> urllib.request.Request | None:
        raise ValueError(f"HTTP redirects are forbidden on loopback transport (status={code}).")


def validate_loopback_url(url: str) -> str:
    """Validate that url uses plain HTTP on 127.0.0.1 with no credentials."""
    if not isinstance(url, str) or not url.strip():
        raise ValueError("URL must be a non-empty string.")
    parsed = urllib.parse.urlsplit(url.strip())
    if parsed.scheme != "http":
        raise ValueError(
            f"Loopback transport requires scheme 'http'; rejected scheme {parsed.scheme!r} in {url!r}."
        )
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Credentials in loopback URL are forbidden.")
    if parsed.hostname != "127.0.0.1":
        raise ValueError(
            f"Loopback transport strictly locked to 127.0.0.1; rejected host {parsed.hostname!r} in {url!r}."
        )
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid port in loopback URL {url!r}.") from exc
    if port is not None and not (1 <= port <= 65535):
        raise ValueError(f"Out-of-range port {port} in loopback URL {url!r}.")
    return url.strip()


def _build_loopback_opener() -> urllib.request.OpenerDirector:
    return urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        _NoRedirectHandler(),
    )


def loopback_get(url: str, timeout_s: float = 1.5) -> tuple[int, bytes]:
    """Perform a proxy-free, redirect-free GET strictly to 127.0.0.1."""
    clean_url = validate_loopback_url(url)
    if timeout_s <= 0:
        raise ValueError("timeout_s must be positive.")
    req = urllib.request.Request(clean_url, method="GET")
    opener = _build_loopback_opener()
    with opener.open(req, timeout=float(timeout_s)) as resp:
        status = int(getattr(resp, "status", 200))
        body = resp.read(65536)
    return status, body


def check_agora_health(
    url: str = "http://127.0.0.1:8766/health",
    timeout_s: float = 1.5,
) -> bool:
    """Probe local AGORA health endpoint on 127.0.0.1.

    Raises ValueError immediately if url targets any host other than 127.0.0.1.
    Returns False on local connection refusal, redirect rejection, malformed HTTP reply, or timeout.
    """
    clean_url = validate_loopback_url(url)
    try:
        status, _ = loopback_get(clean_url, timeout_s=timeout_s)
        return status == 200
    except (urllib.error.URLError, http.client.HTTPException, ValueError, TimeoutError, OSError):
        return False
