import asyncio
import time
import uuid
from collections import defaultdict

import structlog
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from shared.security import safe_trace_id


# ---------------------------------------------------------------------------
# Trace ID — pure ASGI (no BaseHTTPMiddleware overhead)
# ---------------------------------------------------------------------------

class TraceIDMiddleware:
    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = dict(scope.get("headers", []))
        raw_trace = headers.get(b"x-trace-id", b"").decode()
        trace_id = raw_trace if (raw_trace and safe_trace_id(raw_trace)) else str(uuid.uuid4())
        structlog.contextvars.bind_contextvars(trace_id=trace_id)

        async def send_with_trace(message):
            if message["type"] == "http.response.start":
                new_headers = list(message.get("headers", []))
                new_headers.append((b"x-trace-id", trace_id.encode()))
                message = {**message, "headers": new_headers}
            await send(message)

        try:
            await self.app(scope, receive, send_with_trace)
        finally:
            structlog.contextvars.clear_contextvars()


# ---------------------------------------------------------------------------
# Request body size limit — rejects before reading full body into memory
# ---------------------------------------------------------------------------

class RequestSizeLimitMiddleware:
    def __init__(self, app: ASGIApp, max_body_bytes: int = 65_536):  # 64KB
        self.app = app
        self.max_body_bytes = max_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = dict(scope.get("headers", []))
        content_length = headers.get(b"content-length")
        try:
            cl_int = int(content_length) if content_length else 0
        except (ValueError, TypeError):
            cl_int = 0
        if cl_int > self.max_body_bytes:
            response = JSONResponse(
                {"error": "payload_too_large", "message": f"Body exceeds {self.max_body_bytes} bytes"},
                status_code=413,
            )
            await response(scope, receive, send)
            return

        # Guard against chunked transfer with no Content-Length
        bytes_read = 0

        async def limited_receive():
            nonlocal bytes_read
            message = await receive()
            if message["type"] == "http.request":
                bytes_read += len(message.get("body", b""))
                if bytes_read > self.max_body_bytes:
                    response = JSONResponse(
                        {"error": "payload_too_large", "message": f"Body exceeds {self.max_body_bytes} bytes"},
                        status_code=413,
                    )
                    raise _PayloadTooLarge()
            return message

        try:
            await self.app(scope, limited_receive, send)
        except _PayloadTooLarge:
            response = JSONResponse(
                {"error": "payload_too_large", "message": f"Body exceeds {self.max_body_bytes} bytes"},
                status_code=413,
            )
            await response(scope, receive, send)


class _PayloadTooLarge(Exception):
    pass


# ---------------------------------------------------------------------------
# Concurrency limiter — caps in-flight requests to prevent slot exhaustion
# ---------------------------------------------------------------------------

class ConcurrencyLimitMiddleware:
    def __init__(self, app: ASGIApp, max_concurrent: int = 100):
        self.app = app
        self.semaphore = asyncio.Semaphore(max_concurrent)

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        # Skip health checks — they must always be reachable
        if scope.get("path", "").startswith("/health"):
            await self.app(scope, receive, send)
            return

        # semaphore.locked() is the public API for "all slots taken" (Python 3.10+).
        # There is a small race between this check and the acquire below — another
        # coroutine could grab the last slot in between — but that is acceptable:
        # it means one extra request gets through, not a crash. The original code
        # used the private semaphore._value which is not part of the stable API.
        if self.semaphore.locked():
            response = JSONResponse(
                {"error": "service_overloaded", "message": "Too many concurrent requests"},
                status_code=503,
            )
            await response(scope, receive, send)
            return

        async with self.semaphore:
            await self.app(scope, receive, send)


# ---------------------------------------------------------------------------
# Token-bucket rate limiter per client IP
# ---------------------------------------------------------------------------

class RateLimitMiddleware:
    def __init__(self, app: ASGIApp, requests_per_second: int = 10, burst: int = 20):
        self.app = app
        self.rate = requests_per_second
        self.burst = burst
        # NOTE: state is in-process only. Each service replica has its own
        # independent counter — a client hitting 3 replicas sees 3× the limit.
        # For a single-instance dev setup this is correct. A production deployment
        # would use Redis-backed counters (e.g. a sliding window with INCR + EXPIRE).
        self._tokens: dict[str, float] = defaultdict(lambda: float(burst))
        self._last: dict[str, float] = defaultdict(time.monotonic)

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        # Health checks bypass rate limiting
        if scope.get("path", "").startswith("/health"):
            await self.app(scope, receive, send)
            return

        # Evict all entries when the dict grows past 10k to prevent unbounded memory
        # growth from IP-scanning bots. Resets all counters — acceptable as a rare event.
        if len(self._tokens) > 10_000:
            self._tokens.clear()
            self._last.clear()

        client = scope.get("client")
        ip = client[0] if client else "unknown"
        now = time.monotonic()
        elapsed = now - self._last[ip]
        self._last[ip] = now
        self._tokens[ip] = min(self.burst, self._tokens[ip] + elapsed * self.rate)

        if self._tokens[ip] < 1.0:
            response = JSONResponse(
                {"error": "rate_limited", "message": "Too many requests"},
                status_code=429,
                headers={"Retry-After": "1"},
            )
            await response(scope, receive, send)
            return

        self._tokens[ip] -= 1.0
        await self.app(scope, receive, send)
