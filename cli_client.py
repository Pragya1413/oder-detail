"""
cli_client.py

A minimal terminal client. Connects once over WebSocket and just prints
whatever the server pushes — no loop that asks "anything new?" on a timer.

Usage:
    python cli_client.py
    python cli_client.py ws://localhost:8000/ws/orders
"""

import asyncio
import json
import sys

import websockets

DEFAULT_URL = "ws://localhost:8000/ws/orders"


async def main(url: str) -> None:
    print(f"Connecting to {url} ...")
    async with websockets.connect(url) as ws:
        print("Connected. Waiting for order events (Ctrl+C to quit)\n")
        async for raw in ws:
            msg = json.loads(raw)
            op = msg.get("operation")

            if op == "SNAPSHOT":
                print(f"--- initial snapshot: {len(msg['data'])} orders ---")
                for o in msg["data"]:
                    print(f"  #{o['id']} {o['customer_name']:<20} {o['product_name']:<20} [{o['status']}]")
                print("--- listening for live changes ---\n")
                continue

            data = msg.get("data", {})
            if op == "DELETE":
                print(f"[DELETE] order #{data.get('id')}")
            else:
                print(
                    f"[{op}] order #{data.get('id')} "
                    f"{data.get('customer_name')} -> {data.get('product_name')} "
                    f"status={data.get('status')}"
                )


if __name__ == "__main__":
    url = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_URL
    try:
        asyncio.run(main(url))
    except KeyboardInterrupt:
        print("\nBye.")
