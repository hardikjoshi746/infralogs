import asyncio
import os
import random
import time
import uuid
from functools import partial

import bcrypt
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

_hash_semaphore = asyncio.Semaphore(3)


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


async def hash_password(password: str) -> bytes:
    async with _hash_semaphore:
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(
            None,
            partial(bcrypt.hashpw, password.encode(), bcrypt.gensalt()),
        )


class CreateUser(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    email: str = Field(..., min_length=5, max_length=254)
    password: str = Field(..., min_length=8, max_length=128)


class LoginUser(BaseModel):
    email: str = Field(..., min_length=5, max_length=254)
    password: str = Field(..., min_length=8, max_length=128)


@app.get("/health/live")
async def liveness():
    return {"status": "ok", "service": "user"}


@app.get("/health/ready")
async def readiness():
    return {"status": "ok", "service": "user"}


@app.post("/user/register")
async def create_user(request: CreateUser):
    start = time.time()
    await hash_password(request.password)

    logger.info("user.register",
        name_hash=anonymize(request.name),
        email_hash=anonymize(request.email),
        service="user",
    )

    await asyncio.sleep(random.uniform(0.05, 0.5))
    latency_ms = (time.time() - start) * 1000

    if random.random() < 0.2:
        logger.error("user.register.failed",
            email_hash=anonymize(request.email),
            service="user",
            status="error",
            latency_ms=round(latency_ms, 2),
        )
        raise HTTPException(500, {"error_code": "USER_REGISTRATION_FAILED", "message": "User registration failed"})

    logger.info("user.register.success",
        email_hash=anonymize(request.email),
        service="user",
        status="success",
        latency_ms=round(latency_ms, 2),
    )
    return {"id": str(uuid.uuid4()), "status": "created"}


@app.post("/user/login")
async def login_user(request: LoginUser):
    start = time.time()
    logger.info("user.login",
        email_hash=anonymize(request.email),
        service="user",
    )

    await asyncio.sleep(random.uniform(0.05, 0.5))
    latency_ms = (time.time() - start) * 1000

    if random.random() < 0.2:
        logger.error("user.login.failed",
            email_hash=anonymize(request.email),
            service="user",
            status="error",
            latency_ms=round(latency_ms, 2),
        )
        raise HTTPException(500, {"error_code": "USER_LOGIN_FAILED", "message": "User login failed"})

    logger.info("user.login.success",
        email_hash=anonymize(request.email),
        service="user",
        status="success",
        latency_ms=round(latency_ms, 2),
    )
    return {"id": str(uuid.uuid4()), "status": "authenticated"}