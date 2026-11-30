from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import structlog
import time
import uuid
import asyncio
import random


app = FastAPI()
logger = structlog.get_logger()

class CreateUser(BaseModel):
    name: str
    email: str 
    password: str

class LoginUser(BaseModel):
    email: str 
    password: str

@app.post("/user/register")
async def createUser(request: CreateUser):
    currentTime= time.time()
    logger.info("user.request", name=request.name, email=request.email, service="user")
    await asyncio.sleep(random.uniform(0.05, 0.5))
    if random.random() < 0.2:
        logger.error("user.request", name=request.name, email=request.email, service="user", status="error", latency_ms=(time.time() - currentTime)*1000)
        raise HTTPException(500, "User registration failed")
    logger.info("user.request", name=request.name, email=request.email, service="user", status="success", latency_ms=(time.time() - currentTime)*1000)
    return {'id': uuid.uuid4(), 'name': request.name, 'email': request.email}

@app.post("/user/login")
async def loginUser(request: LoginUser):
    currentTime= time.time()
    logger.info("user.request", email=request.email, service="user")
    await asyncio.sleep(random.uniform(0.05, 0.5))
    if random.random() < 0.2:
        logger.error("user.request", email=request.email, service="user", status="error", latency_ms=(time.time() - currentTime)*1000)
        raise HTTPException(500, "User login failed")
    logger.info("user.request", email=request.email, service="user", status="success", latency_ms=(time.time() - currentTime)*1000)
    return {'id': uuid.uuid4(), 'email': request.email}    
