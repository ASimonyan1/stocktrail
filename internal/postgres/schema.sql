CREATE TABLE IF NOT EXISTS products (
    sku text COLLATE "C" PRIMARY KEY,
    available integer NOT NULL CHECK (available >= 0),
    price bigint NOT NULL CHECK (price > 0)
);

CREATE TABLE IF NOT EXISTS orders (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    request_key text NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS order_items (
    order_id bigint NOT NULL REFERENCES orders (id),
    sku text COLLATE "C" NOT NULL REFERENCES products (sku),
    qty integer NOT NULL CHECK (qty > 0),
    unit_price bigint NOT NULL CHECK (unit_price > 0),
    PRIMARY KEY (order_id, sku)
);

-- Prices are in kopecks. Restarting the service must not replenish inventory.
INSERT INTO products (sku, available, price)
VALUES ('CAP', 10, 129900), ('MUG', 5, 79900), ('TEE', 20, 189900)
ON CONFLICT (sku) DO NOTHING;
