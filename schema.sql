-- schema.sql
-- Creates the orders table and wires up LISTEN/NOTIFY so Postgres itself
-- announces every insert/update/delete, instead of clients polling for changes.

CREATE TABLE IF NOT EXISTS orders (
    id              SERIAL PRIMARY KEY,
    customer_name   TEXT NOT NULL,
    product_name    TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'shipped', 'delivered')),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Keep updated_at accurate on every UPDATE.
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_orders_set_updated_at ON orders;
CREATE TRIGGER trg_orders_set_updated_at
    BEFORE UPDATE ON orders
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();

-- Core of the design: a trigger function that fires on every row change
-- and pushes a JSON payload down the 'orders_channel' using pg_notify.
-- This runs INSIDE the same transaction as the write, so a notification
-- is only ever sent for changes that actually committed.
CREATE OR REPLACE FUNCTION notify_orders_change()
RETURNS TRIGGER AS $$
DECLARE
    payload JSON;
BEGIN
    IF (TG_OP = 'DELETE') THEN
        payload = json_build_object(
            'operation', TG_OP,
            'data', row_to_json(OLD)
        );
    ELSE
        payload = json_build_object(
            'operation', TG_OP,
            'data', row_to_json(NEW)
        );
    END IF;

    -- pg_notify has an ~8000 byte payload limit. A single 'orders' row is
    -- tiny, so this is safe here. For wider tables you'd notify with just
    -- the id/operation and have the listener fetch the row separately.
    PERFORM pg_notify('orders_channel', payload::text);

    RETURN NULL; -- result ignored for AFTER triggers
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_orders_notify ON orders;
CREATE TRIGGER trg_orders_notify
    AFTER INSERT OR UPDATE OR DELETE ON orders
    FOR EACH ROW
    EXECUTE FUNCTION notify_orders_change();

-- A few sample rows to play with.
INSERT INTO orders (customer_name, product_name, status) VALUES
    ('Alice Johnson', 'Wireless Mouse', 'pending'),
    ('Bob Smith', 'Mechanical Keyboard', 'shipped')
ON CONFLICT DO NOTHING;
