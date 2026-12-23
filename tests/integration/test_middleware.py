import asyncio
import uuid
import pytest
import httpx
from fastapi import FastAPI, Request

from shared.middleware import (
    TraceIDMiddleware,
    RequestSizeLimitMiddleware,
    ConcurrencyLimitMiddleware,
    RateLimitMiddleware,
)


def make_app(*middleware_specs):
    """Build a minimal FastAPI app wrapped with the given middleware.
    middleware_specs: list of (MiddlewareClass, kwargs_dict) tuples.
    """
    app = FastAPI()

    @app.get("/ping")
    async def ping():
        return {"ok": True}

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.post("/data")
    async def data(request: Request):
        body = await request.body()
        return {"bytes": len(body)}

    for cls, kwargs in reversed(middleware_specs):
        app = cls(app, **kwargs)

    return app


def make_client(app):
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    )


# ---------------------------------------------------------------------------
# TraceIDMiddleware
# ---------------------------------------------------------------------------

class TestTraceIDMiddleware:
    async def test_response_contains_trace_id_header(self):
        app = make_app((TraceIDMiddleware, {}))
        async with make_client(app) as client:
            r = await client.get("/ping")
        assert "x-trace-id" in r.headers

    async def test_valid_client_trace_id_echoed_back(self):
        app = make_app((TraceIDMiddleware, {}))
        trace = "my-trace-abc123"
        async with make_client(app) as client:
            r = await client.get("/ping", headers={"x-trace-id": trace})
        assert r.headers["x-trace-id"] == trace

    async def test_invalid_trace_id_replaced_with_uuid(self):
        app = make_app((TraceIDMiddleware, {}))
        async with make_client(app) as client:
            r = await client.get("/ping", headers={"x-trace-id": "bad trace id!"})
        returned = r.headers["x-trace-id"]
        assert returned != "bad trace id!"
        uuid.UUID(returned)  # raises ValueError if not a valid UUID

    async def test_no_trace_id_generates_uuid(self):
        app = make_app((TraceIDMiddleware, {}))
        async with make_client(app) as client:
            r = await client.get("/ping")
        uuid.UUID(r.headers["x-trace-id"])

    async def test_trace_id_max_length_accepted(self):
        app = make_app((TraceIDMiddleware, {}))
        trace = "a" * 64
        async with make_client(app) as client:
            r = await client.get("/ping", headers={"x-trace-id": trace})
        assert r.headers["x-trace-id"] == trace

    async def test_trace_id_over_max_length_replaced(self):
        app = make_app((TraceIDMiddleware, {}))
        trace = "a" * 65
        async with make_client(app) as client:
            r = await client.get("/ping", headers={"x-trace-id": trace})
        assert r.headers["x-trace-id"] != trace


# ---------------------------------------------------------------------------
# RequestSizeLimitMiddleware
# ---------------------------------------------------------------------------

class TestRequestSizeLimitMiddleware:
    async def test_small_body_passes(self):
        app = make_app((RequestSizeLimitMiddleware, {"max_body_bytes": 100}))
        async with make_client(app) as client:
            r = await client.post("/data", content=b"x" * 50)
        assert r.status_code == 200

    async def test_body_at_limit_passes(self):
        app = make_app((RequestSizeLimitMiddleware, {"max_body_bytes": 100}))
        async with make_client(app) as client:
            r = await client.post("/data", content=b"x" * 100)
        assert r.status_code == 200

    async def test_body_over_limit_rejected(self):
        app = make_app((RequestSizeLimitMiddleware, {"max_body_bytes": 100}))
        async with make_client(app) as client:
            r = await client.post("/data", content=b"x" * 101)
        assert r.status_code == 413
        assert r.json()["error"] == "payload_too_large"

    async def test_413_response_has_message(self):
        app = make_app((RequestSizeLimitMiddleware, {"max_body_bytes": 100}))
        async with make_client(app) as client:
            r = await client.post("/data", content=b"x" * 200)
        body = r.json()
        assert "error" in body and "message" in body

    async def test_get_request_no_body_passes(self):
        app = make_app((RequestSizeLimitMiddleware, {"max_body_bytes": 100}))
        async with make_client(app) as client:
            r = await client.get("/ping")
        assert r.status_code == 200


# ---------------------------------------------------------------------------
# ConcurrencyLimitMiddleware
# ---------------------------------------------------------------------------

class TestConcurrencyLimitMiddleware:
    async def test_request_within_limit_succeeds(self):
        app = make_app((ConcurrencyLimitMiddleware, {"max_concurrent": 5}))
        async with make_client(app) as client:
            r = await client.get("/ping")
        assert r.status_code == 200

    async def test_health_bypasses_semaphore(self):
        app = make_app((ConcurrencyLimitMiddleware, {"max_concurrent": 1}))
        async with make_client(app) as client:
            r = await client.get("/health")
        assert r.status_code == 200

    async def test_overloaded_returns_503(self):
        slow_app = FastAPI()

        @slow_app.get("/slow")
        async def slow():
            await asyncio.sleep(0.1)
            return {"ok": True}

        wrapped = ConcurrencyLimitMiddleware(slow_app, max_concurrent=1)

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=wrapped),
            base_url="http://test",
        ) as client:
            results = await asyncio.gather(
                client.get("/slow"),
                client.get("/slow"),
                return_exceptions=True,
            )

        status_codes = [r.status_code for r in results if hasattr(r, "status_code")]
        assert 503 in status_codes


# ---------------------------------------------------------------------------
# RateLimitMiddleware
# ---------------------------------------------------------------------------

class TestRateLimitMiddleware:
    async def test_first_request_within_burst_succeeds(self):
        app = make_app((RateLimitMiddleware, {"requests_per_second": 10, "burst": 20}))
        async with make_client(app) as client:
            r = await client.get("/ping")
        assert r.status_code == 200

    async def test_burst_exhausted_returns_429(self):
        app = make_app((RateLimitMiddleware, {"requests_per_second": 1, "burst": 3}))
        async with make_client(app) as client:
            responses = [await client.get("/ping") for _ in range(5)]
        assert any(r.status_code == 429 for r in responses)

    async def test_429_has_retry_after_header(self):
        app = make_app((RateLimitMiddleware, {"requests_per_second": 1, "burst": 1}))
        async with make_client(app) as client:
            await client.get("/ping")
            r = await client.get("/ping")
        if r.status_code == 429:
            assert "retry-after" in r.headers

    async def test_health_bypasses_rate_limit(self):
        app = make_app((RateLimitMiddleware, {"requests_per_second": 1, "burst": 1}))
        async with make_client(app) as client:
            await client.get("/ping")  # exhaust the single token
            r = await client.get("/health")
        assert r.status_code == 200
