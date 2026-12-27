import asyncio
import os
import random
import time
import uuid

import structlog
from fastapi import FastAPI, HTTPException, Path, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from shared.logging import configure_logging
from shared.middleware import (
    ConcurrencyLimitMiddleware,
    RateLimitMiddleware,
    RequestSizeLimitMiddleware,
    TraceIDMiddleware,
)
from shared.security import anonymize

configure_logging()

_is_prod = os.getenv("ENV") == "production"

app = FastAPI(
    docs_url=None if _is_prod else "/docs",
    redoc_url=None,
    openapi_url=None if _is_prod else "/openapi.json",
)
app.add_middleware(TraceIDMiddleware)
app.add_middleware(RequestSizeLimitMiddleware, max_body_bytes=65_536)
app.add_middleware(ConcurrencyLimitMiddleware, max_concurrent=100)
app.add_middleware(RateLimitMiddleware, requests_per_second=10, burst=20)

logger = structlog.get_logger()


@app.exception_handler(RequestValidationError)
async def validation_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=422,
        content={"error_code": "VALIDATION_ERROR", "message": "Invalid request"},
    )


@app.exception_handler(Exception)
async def generic_handler(request: Request, exc: Exception):
    logger.error("unhandled_exception", error=type(exc).__name__)
    return JSONResponse(
        status_code=500,
        content={"error_code": "INTERNAL_ERROR", "message": "Internal server error"},
    )


class CreateOrder(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=64)
    item: str = Field(..., min_length=1, max_length=256)
    quantity: int = Field(..., gt=0, le=10_000)
    price: float = Field(..., gt=0, le=1_000_000)


@app.get("/health/live")
async def liveness():
    return {"status": "ok", "service": "order"}


@app.get("/health/ready")
async def readiness():
    return {"status": "ok", "service": "order"}


@app.post("/order/create")
async def create_order(request: CreateOrder):
    start = time.time()
    logger.info("order.create",
        user_id_hash=anonymize(request.user_id),
        quantity=request.quantity,  # numeric signal — safe for anomaly detection
        service="order",
        # item and price are omitted: purchase details are sensitive business data
        # and add no signal for anomaly detection.
    )

    await asyncio.sleep(random.uniform(0.05, 0.5))
    latency_ms = (time.time() - start) * 1000

    if random.random() < 0.2:
        logger.error("order.create.failed",
            user_id_hash=anonymize(request.user_id),
            service="order",
            status="error",
            latency_ms=round(latency_ms, 2),
        )
        raise HTTPException(500, {"error_code": "ORDER_CREATION_FAILED", "message": "Order creation failed"})

    order_id = str(uuid.uuid4())
    logger.info("order.create.success",
        user_id_hash=anonymize(request.user_id),
        order_id=order_id,
        service="order",
        status="success",
        latency_ms=round(latency_ms, 2),
    )
    return {"order_id": order_id, "status": "created"}


@app.get("/order/{order_id}")
async def get_order(
    order_id: str = Path(..., min_length=1, max_length=36, pattern=r"^[a-f0-9\-]+$")
):
    start = time.time()
    logger.info("order.get", order_id=order_id, service="order")

    await asyncio.sleep(random.uniform(0.05, 0.5))
    latency_ms = (time.time() - start) * 1000

    if random.random() < 0.2:
        logger.error("order.get.failed",
            order_id=order_id,
            service="order",
            status="error",
            latency_ms=round(latency_ms, 2),
        )
        raise HTTPException(500, {"error_code": "ORDER_FETCH_FAILED", "message": "Order fetch failed"})

    logger.info("order.get.success",
        order_id=order_id,
        service="order",
        status="success",
        latency_ms=round(latency_ms, 2),
    )
    return {"order_id": order_id}
