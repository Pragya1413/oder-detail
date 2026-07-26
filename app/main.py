
import json
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from app import database
from app.models import OrderCreate, OrderStatusUpdate
from app.ws_manager import manager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("main")


def handle_notify(connection, pid, channel, payload) -> None:
    """Callback invoked by asyncpg the moment Postgres delivers a NOTIFY on
    'orders_channel'. This runs inside asyncpg's event loop integration —
    no polling, no timers. We just hand the payload to the broadcaster."""
    try:
        message = json.loads(payload)
    except json.JSONDecodeError:
        logger.warning("Received non-JSON payload: %s", payload)
        return

    logger.info("NOTIFY received: %s", message.get("operation"))

    # Schedule the broadcast on the running event loop.
    import asyncio
    asyncio.create_task(manager.broadcast(message))


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    await database.init_pool()
    conn = await database.get_listener_connection()
    await conn.add_listener("orders_channel", handle_notify)
    logger.info("Listening on 'orders_channel' for order changes...")

    yield

    # Shutdown
    conn = database.listener_conn
    if conn is not None:
        await conn.remove_listener("orders_channel", handle_notify)
    await database.close_listener_connection()
    await database.close_pool()


app = FastAPI(title="Realtime Orders", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/orders")
async def list_orders():
    """Plain REST snapshot — useful for testing/debugging with curl. This
    is NOT how updates are delivered to connected clients; that's the
    websocket's job. POST/PATCH/DELETE below are ordinary writes too —
    none of them broadcast anything themselves."""
    orders = await database.fetch_all_orders()
    return {"orders": orders}


@app.post("/orders", status_code=201)
async def create_order(payload: OrderCreate):
    """Plain write. We don't touch WebSocket clients here at all — the
    trigger in schema.sql fires NOTIFY, the listener in this same process
    picks it up, and manager.broadcast() runs from handle_notify(), not
    from this endpoint. That's the point: this code would behave
    identically if broadcasting weren't wired up at all."""
    order = await database.insert_order(
        payload.customer_name, payload.product_name, payload.status
    )
    return order


@app.patch("/orders/{order_id}")
async def update_order(order_id: int, payload: OrderStatusUpdate):
    order = await database.update_order_status(order_id, payload.status)
    if order is None:
        raise HTTPException(status_code=404, detail="Order not found")
    return order


@app.delete("/orders/{order_id}", status_code=204)
async def remove_order(order_id: int):
    deleted = await database.delete_order(order_id)
    if not deleted:
        raise HTTPException(status_code=404, detail="Order not found")


@app.websocket("/ws/orders")
async def orders_ws(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        # Send the current state once on connect so the client has a
        # baseline, then rely entirely on push notifications after this.
        snapshot = await database.fetch_all_orders()
        await websocket.send_text(
            json.dumps({"operation": "SNAPSHOT", "data": snapshot}, default=str)
        )
        while True:
            # We don't expect messages from the client, but awaiting
            # receive() is how we detect disconnects promptly.
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        manager.disconnect(websocket)


@app.get("/")
async def health():
    return {"status": "ok", "connected_clients": len(manager.active_connections)}
