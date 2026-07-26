# Realtime Orders — DB change propagation without polling

A backend that pushes live updates to connected clients whenever rows in
the `orders` table are inserted, updated, or deleted — using **PostgreSQL
LISTEN/NOTIFY** and **FastAPI WebSockets**. No client or server-side
polling loop exists anywhere in this system.

## Architecture

```
 ┌────────────┐   INSERT/UPDATE/DELETE   ┌──────────────────┐
 │   orders   │ ───────────────────────▶ │  AFTER trigger    │
 │   table    │                          │  notify_orders_   │
 └────────────┘                          │  change()         │
                                          └─────────┬────────┘
                                                     │ pg_notify('orders_channel', json)
                                                     ▼
                                          ┌──────────────────┐
                                          │ dedicated asyncpg │
                                          │ LISTEN connection │
                                          │ (main.py)         │
                                          └─────────┬────────┘
                                                     │ in-process callback
                                                     ▼
                                          ┌──────────────────┐
                                          │ ConnectionManager │
                                          │ .broadcast()      │
                                          └─────────┬────────┘
                                                     │ WebSocket push
                                       ┌─────────────┼─────────────┐
                                       ▼             ▼             ▼
                                  browser client  CLI client   ...more clients
```

## Why this approach (design thinking)

**The core requirement is "no frequent polling."** That rules out clients
repeatedly hitting a `GET /orders` endpoint, and it also rules out the
*server* repeatedly querying Postgres for "what changed since last time."
Postgres already has a built-in mechanism for exactly this: `LISTEN` /
`NOTIFY`, a lightweight pub-sub channel that lives inside the database
itself.

- **A trigger, not application code, fires the notification.** The
  `AFTER INSERT OR UPDATE OR DELETE` trigger runs `pg_notify` inside the
  same transaction as the write. This means a notification is only ever
  sent for a change that actually committed — no risk of notifying about
  a write that later rolled back, and no risk of missing a write because
  some application code path forgot to call a "notify clients" function.
  Any tool that writes to `orders` (this API, a cron job, a DBA doing a
  manual `UPDATE`) automatically triggers updates, since the notification
  logic lives at the data layer, not the application layer.

- **One dedicated connection does the listening.** `asyncpg` keeps a
  persistent connection open and registers a callback for
  `orders_channel`. Postgres delivers notifications over that connection
  asynchronously and instantly. This connection is kept separate from the
  regular connection pool used for normal queries, since mixing LISTEN
  traffic into a pool that also serves ad-hoc queries is a common source
  of dropped or delayed notifications.

- **WebSockets carry the push to clients.** Once the backend process
  receives a `NOTIFY` payload, it broadcasts the parsed JSON to every
  currently-connected WebSocket client. Clients open one long-lived
  connection and simply react to messages — there's nothing for them to
  ask for.

- **A one-time snapshot on connect, not a repeating one.** When a client
  first connects, it receives a `SNAPSHOT` message with the current table
  contents so the UI isn't empty. After that single fetch, every update is
  delivered purely by push.

### Scalability notes

- This implementation runs a single FastAPI process holding the WebSocket
  connections and the LISTEN connection in memory. That's the simplest
  correct version and is fine up to a meaningful number of concurrent
  clients on one box.
- **To scale horizontally** (multiple API instances behind a load
  balancer), the in-memory `ConnectionManager` would need to be replaced
  with a shared broadcast layer — e.g. each instance still does its own
  `LISTEN`, but instead of only broadcasting to its own local WebSocket
  set, it publishes to a Redis Pub/Sub channel (or similar) that every
  instance subscribes to, so a client connected to instance B still hears
  about a change delivered to instance A. Only one instance needs to hold
  the actual Postgres `LISTEN` connection if you want to avoid duplicate
  notifications, or all instances can `LISTEN` independently since
  `NOTIFY` fans out to every listener for free.
- The `pg_notify` payload carries the full row, which keeps this demo
  simple. For wider tables, the payload should carry just the primary key
  and operation type, with clients (or the backend) fetching the full row
  separately — `pg_notify` has an ~8000 byte payload limit and large
  payloads also slow down the write transaction itself.
- WebSockets were chosen over Server-Sent Events (SSE) or long-polling
  because they're bidirectional (useful if this grows to include client
  acks or subscriptions to specific customers/products) and are well
  supported by both browsers and simple scripts. SSE would have been a
  reasonable simpler alternative since this demo is server-to-client only.

## Project structure

```
realtime-orders/
├── schema.sql        # table, trigger function, and triggers
├── requirements.txt
├── app/
│   ├── main.py        # FastAPI app: startup listener, REST + WS endpoints
│   ├── database.py    # connection pool + dedicated LISTEN connection
│   └── ws_manager.py  # tracks & broadcasts to connected WebSocket clients
├── client.html         # browser client (open directly in a browser)
├── cli_client.py       # terminal client
└── README.md
```

## How to run it

### 1. Start PostgreSQL and load the schema

Using a local Postgres install, or Docker:

```bash
docker run --name orders-pg -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=orders_db -p 5432:5432 -d postgres:16

psql "postgresql://postgres:postgres@localhost:5432/orders_db" -f schema.sql
```

### 2. Install dependencies

```bash
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Run the API

```bash
export DATABASE_URL="postgresql://postgres:postgres@localhost:5432/orders_db"
uvicorn app.main:app --reload
```

You should see `Listening on 'orders_channel' for order changes...` in the
logs.

### 4. Watch it update live

**Browser:** open `client.html` directly in a browser (double-click, or
`open client.html`). It connects to `ws://localhost:8000/ws/orders`.

**CLI:**
```bash
python cli_client.py
```

**Trigger some changes** in a second terminal, e.g.:
```bash
psql "postgresql://postgres:postgres@localhost:5432/orders_db" -c \
  "INSERT INTO orders (customer_name, product_name, status) VALUES ('Carol Lee', 'USB-C Hub', 'pending');"

psql "postgresql://postgres:postgres@localhost:5432/orders_db" -c \
  "UPDATE orders SET status = 'shipped' WHERE customer_name = 'Carol Lee';"

psql "postgresql://postgres:postgres@localhost:5432/orders_db" -c \
  "DELETE FROM orders WHERE customer_name = 'Carol Lee';"
```

Both the browser page and the CLI client should show each change
immediately, with no refresh or delay.

### REST endpoints

These are ordinary CRUD writes — none of them talk to WebSocket clients
directly. Each just changes a row; the trigger + listener + broadcaster
pipeline is what turns that into a push, and it fires identically if the
row is instead changed by `psql`.

- `GET /orders` — current snapshot (useful for debugging).
- `POST /orders` — create an order, e.g.
  `{"customer_name": "Carol Lee", "product_name": "USB-C Hub", "status": "pending"}`
- `PATCH /orders/{id}` — update status, e.g. `{"status": "shipped"}`
- `DELETE /orders/{id}` — remove an order.
- `GET /` — health check + count of currently connected WebSocket clients.
- `WS /ws/orders` — the real-time channel; sends one `SNAPSHOT` on connect,
  then `INSERT`/`UPDATE`/`DELETE` messages as they happen.

## Testing it without a UI

```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_name": "Carol Lee", "product_name": "USB-C Hub", "status": "pending"}'

curl -X PATCH http://localhost:8000/orders/1 -H "Content-Type: application/json" -d '{"status": "shipped"}'

curl -X DELETE http://localhost:8000/orders/1
```

Run `python cli_client.py` in another terminal first and each of these
shows up the instant it happens — no refresh, no delay. To prove the
notification really lives at the database layer, not in this API's code,
you can trigger the same events straight from `psql` and watch the same
client pick them up:

```bash
psql "postgresql://postgres:postgres@localhost:5432/orders_db" -c \
  "UPDATE orders SET status = 'delivered' WHERE id = 1;"
```
