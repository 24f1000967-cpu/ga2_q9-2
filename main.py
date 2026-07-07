import asyncio
import time
from typing import Dict, Optional, Tuple
 
from fastapi import FastAPI, Header, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel
 
# ---------------------------------------------------------------------------
# Assigned values
# ---------------------------------------------------------------------------
TOTAL_ORDERS = 51
RATE_LIMIT = 19
WINDOW_SECONDS = 10
 
app = FastAPI()
 
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Retry-After"],
)
 
# ---------------------------------------------------------------------------
# Fixed catalog: IDs 1..TOTAL_ORDERS
# ---------------------------------------------------------------------------
CATALOG = [
    {"id": i, "item": f"Item {i}", "amount": round(10 + i * 1.5, 2), "status": "catalog"}
    for i in range(1, TOTAL_ORDERS + 1)
]
 
# ---------------------------------------------------------------------------
# Idempotency store: key -> order dict
# ---------------------------------------------------------------------------
idempotency_store: Dict[str, dict] = {}
_next_id = TOTAL_ORDERS + 1
_id_lock = asyncio.Lock()
 
# ---------------------------------------------------------------------------
# Rate limiting: client_id -> (window_start_epoch, count)
# ---------------------------------------------------------------------------
rate_buckets: Dict[str, Tuple[float, int]] = {}
_rl_lock = asyncio.Lock()
 
 
@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    if request.method == "OPTIONS":
        return await call_next(request)
 
    client_id = request.headers.get("X-Client-Id", "anonymous")
    now = time.time()
 
    async with _rl_lock:
        window_start, count = rate_buckets.get(client_id, (now, 0))
        if now - window_start >= WINDOW_SECONDS:
            window_start, count = now, 0
 
        if count >= RATE_LIMIT:
            retry_after = max(1, int(WINDOW_SECONDS - (now - window_start)) + 1)
            return JSONResponse(
                status_code=429,
                content={"detail": "rate limit exceeded"},
                headers={
                    "Retry-After": str(retry_after),
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Expose-Headers": "Retry-After",
                },
            )
 
        count += 1
        rate_buckets[client_id] = (window_start, count)
 
    return await call_next(request)
 
 
class OrderCreate(BaseModel):
    item: Optional[str] = None
    amount: Optional[float] = None
 
 
@app.post("/orders", status_code=201)
async def create_order(
    payload: Optional[OrderCreate] = None,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
):
    global _next_id
 
    if idempotency_key and idempotency_key in idempotency_store:
        return JSONResponse(content=idempotency_store[idempotency_key], status_code=200)
 
    async with _id_lock:
        new_id = _next_id
        _next_id += 1
 
    order = {
        "id": new_id,
        "item": (payload.item if payload and payload.item else f"Order {new_id}"),
        "amount": (payload.amount if payload and payload.amount is not None else 0.0),
        "status": "created",
    }
 
    if idempotency_key:
        idempotency_store[idempotency_key] = order
 
    return JSONResponse(content=order, status_code=201)
 
 
@app.get("/orders")
async def list_orders(
    limit: int = Query(default=10, ge=1),
    cursor: Optional[str] = Query(default=None),
):
    try:
        start = int(cursor) if cursor is not None else 0
    except ValueError:
        start = 0
 
    start = max(0, min(start, len(CATALOG)))
    end = min(start + limit, len(CATALOG))
    items = CATALOG[start:end]
    next_cursor = str(end) if end < len(CATALOG) else None
 
    return {
        "items": items,
        "orders": items,
        "next_cursor": next_cursor,
        "next": next_cursor,
    }
 
 
@app.get("/")
async def root():
    return {"status": "ok"}
@app.get("/")
async def root():
    return {"status": "ok"}
