from __future__ import annotations

import hmac
import json
import secrets
from collections.abc import Iterable
from http import HTTPStatus
from typing import Final

from starlette.types import ASGIApp, Message, Receive, Scope, Send

_MUTATING_METHODS: Final = frozenset({"POST", "PUT", "PATCH", "DELETE"})
_SECURITY_HEADERS: Final = (
    (
        b"content-security-policy",
        b"default-src 'self'; connect-src 'self'; img-src 'self' data:; "
        b"object-src 'none'; script-src 'self'; style-src 'self'; "
        b"base-uri 'none'; form-action 'self'; frame-ancestors 'none'",
    ),
    (b"permissions-policy", b"camera=(), geolocation=(), microphone=()"),
    (b"referrer-policy", b"no-referrer"),
    (b"x-content-type-options", b"nosniff"),
    (b"x-frame-options", b"DENY"),
)


class BrowserSecurity:
    def __init__(
        self,
        *,
        allowed_hosts: Iterable[str] = ("127.0.0.1", "localhost", "[::1]"),
        csrf_token: str | None = None,
    ) -> None:
        hosts = frozenset(host.casefold() for host in allowed_hosts)
        if not hosts:
            raise ValueError("at least one browser host must be allowed")
        self.allowed_hosts = hosts
        self.csrf_token = csrf_token or secrets.token_urlsafe(32)


class LocalBrowserSecurityMiddleware:
    """Protect a loopback-only application from browser-originated cross-site requests."""

    def __init__(self, app: ASGIApp, security: BrowserSecurity) -> None:
        self._app = app
        self._security = security

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        headers = _request_headers(scope)
        host_header = headers.get("host", "")
        host = _hostname(host_header)
        if host not in self._security.allowed_hosts:
            await _send_error(
                send=send,
                status=HTTPStatus.BAD_REQUEST,
                detail="This Oracle server accepts loopback browser hosts only.",
            )
            return

        method = str(scope.get("method", "GET")).upper()
        path = str(scope.get("path", ""))
        if method in _MUTATING_METHODS and path.startswith("/api/"):
            error = self._mutation_error(headers, host_header)
            if error is not None:
                await _send_error(
                    send=send,
                    status=HTTPStatus.FORBIDDEN,
                    detail=error,
                )
                return

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                response_headers = list(message.get("headers", []))
                response_headers.extend(_SECURITY_HEADERS)
                if path.startswith("/api/") or not path.startswith("/assets/"):
                    response_headers.append((b"cache-control", b"no-store"))
                message["headers"] = response_headers
            await send(message)

        await self._app(scope, receive, send_with_headers)

    def _mutation_error(self, headers: dict[str, str], host_header: str) -> str | None:
        content_type = headers.get("content-type", "").split(";", 1)[0].strip().casefold()
        if content_type != "application/json":
            return "State-changing requests must use application/json."

        origin = headers.get("origin")
        if origin != f"http://{host_header}":
            return "State-changing requests must come from this Oracle origin."

        fetch_site = headers.get("sec-fetch-site")
        if fetch_site is not None and fetch_site.casefold() != "same-origin":
            return "Cross-site state-changing requests are not accepted."

        supplied_token = headers.get("x-csrf-token", "")
        if not hmac.compare_digest(supplied_token, self._security.csrf_token):
            return "The browser session token is missing or invalid."
        return None


def _request_headers(scope: Scope) -> dict[str, str]:
    return {
        key.decode("latin-1").casefold(): value.decode("latin-1")
        for key, value in scope.get("headers", [])
    }


def _hostname(host_header: str) -> str:
    value = host_header.strip().casefold()
    if value.startswith("["):
        closing = value.find("]")
        return value[: closing + 1] if closing >= 0 else value
    return value.split(":", 1)[0]


async def _send_error(*, send: Send, status: HTTPStatus, detail: str) -> None:
    body = json.dumps({"detail": detail}, separators=(",", ":")).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": int(status),
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode("ascii")),
                *_SECURITY_HEADERS,
                (b"cache-control", b"no-store"),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})
