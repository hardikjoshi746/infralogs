from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import asyncio
import random
import structlog
import time


app = FastAPI()
logger = structlog.get_logger()

class PaymentRequest(BaseModel):
    user_id: str 
    amount: float

@app.post("/payment/process")
async def processPayement(request: PaymentRequest):
    logger.info("payment.request", user_id=request.user_id, amount=request.amount, service="payment")
    currentTime = time.time()
    await asyncio.sleep(random.uniform(0.05, 0.5))
    if random.random() < 0.2:
        logger.error("payment.request", user_id=request.user_id, amount=request.amount, service="payment", status="error", latency_ms=(time.time() - currentTime)*1000)
        raise HTTPException(500, "Payment processing failed")
    logger.info("payment.request", user_id=request.user_id, amount=request.amount, service="payment", status="success", latency_ms=(time.time() - currentTime)*1000)
    return {"status": "success", "user_id": request.user_id, "amount": request.amount}
    
    