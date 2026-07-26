"""
ws_manager.py

Tracks connected WebSocket clients and broadcasts messages to all of them.
This is the "last mile" of the pipeline: Postgres NOTIFY -> asyncpg listener
-> ConnectionManager.broadcast -> every open browser/CLI socket.

For a single-process deployment this in-memory set is enough. For multiple
app instances behind a load balancer, you'd swap this for a shared pub/sub
(e.g. Redis) so a NOTIFY seen by instance A also reaches clients connected
to instance B — noted in the README's scaling section.
"""

import json
import logging
from fastapi import WebSocket

logger = logging.getLogger("ws_manager")


class ConnectionManager:
    def __init__(self) -> None:
        self.active_connections: set[WebSocket] = set()

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active_connections.add(websocket)
        logger.info("Client connected. Total: %d", len(self.active_connections))

    def disconnect(self, websocket: WebSocket) -> None:
        self.active_connections.discard(websocket)
        logger.info("Client disconnected. Total: %d", len(self.active_connections))

    async def broadcast(self, message: dict) -> None:
        """Send a JSON message to every connected client. Dead sockets are
        cleaned up rather than allowed to break the broadcast for everyone."""
        data = json.dumps(message, default=str)
        dead: list[WebSocket] = []
        for connection in self.active_connections:
            try:
                await connection.send_text(data)
            except Exception:
                dead.append(connection)
        for connection in dead:
            self.disconnect(connection)


manager = ConnectionManager()
