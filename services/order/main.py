from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import structlog
import time
import uuid
import asyncio
import random


app = FastAPI()
logger = structlog.get_logger()

class CreateOrder(BaseModel):
    user_id: str
    item: str 
    quantity: int
    price: float


@app.post("/order/create")
async def createOrder(request: CreateOrder):
    currentTime= time.time()
    logger.info("order.request", item=request.item, quantity=request.quantity, price=request.price, service="order")
    await asyncio.sleep(random.uniform(0.05, 0.5))
    if random.random() < 0.2:
        logger.error("order.request", item=request.item, quantity=request.quantity, price=request.price, service="order", status="error", latency_ms=(time.time() - currentTime)*1000)
        raise HTTPException(500, "order creation failed")
    logger.info("order.request", item=request.item, quantity=request.quantity, price=request.price, service="order", status="success", latency_ms=(time.time() - currentTime)*1000)
    return {'order_id': uuid.uuid4(), 'item': request.item, 'quantity':request.quantity, 'price':request.price}

@app.get("/order/{order_id}")
async def getOrder(order_id: str):
    currentTime= time.time()
    logger.info("order.request", order_id=order_id, service="order")
    await asyncio.sleep(random.uniform(0.05, 0.5)) 
    if random.random() < 0.2: 
        logger.error("order.request", order_id=order_id, service="order", status="error", latency_ms=(time.time() - currentTime)*1000)
        raise HTTPException(500, "order fetch failed")
    logger.info("order.request", order_id=order_id, service="order", status="success", latency_ms=(time.time() - currentTime)*1000)
    return {'order_id' : order_id}