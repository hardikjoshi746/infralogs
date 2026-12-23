import asyncio
import os
import random
import time
import uuid

import structlog
from fastapi import FastAPI, HTTPException, Request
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


class PaymentRequest(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=64)
    amount: float = Field(..., gt=0, le=1_000_000)


@app.get("/health/live")
async def liveness():
    return {"status": "ok", "service": "payment"}


@app.get("/health/ready")
async def readiness():
    return {"status": "ok", "service": "payment"}


@app.post("/payment/process")
async def process_payment(request: PaymentRequest):
    start = time.time()
    logger.info("payment.request", user_id_hash=anonymize(request.user_id), service="payment")

    await asyncio.sleep(random.uniform(0.05, 0.5))
    latency_ms = (time.time() - start) * 1000

    if random.random() < 0.2:
        logger.error("payment.failed",
            user_id_hash=anonymize(request.user_id),
            service="payment",
            status="error",
            latency_ms=round(latency_ms, 2),
        )
        raise HTTPException(500, {"error_code": "PAYMENT_PROCESSING_FAILED", "message": "Payment processing failed"})

    logger.info("payment.success",
        user_id_hash=anonymize(request.user_id),
        service="payment",
        status="success",
        latency_ms=round(latency_ms, 2),
    )
    return {"status": "success", "transaction_id": str(uuid.uuid4())}
