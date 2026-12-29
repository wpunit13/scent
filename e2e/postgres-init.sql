CREATE TABLE IF NOT EXISTS metrics (
    region varchar NOT NULL,
    day date NOT NULL,
    value double precision
);

TRUNCATE TABLE metrics;

INSERT INTO metrics
SELECT r.region,
       DATE '2024-01-01' + g,
       g * 1.5
FROM (VALUES ('us-east'), ('us-west'), ('eu-west')) AS r(region)
CROSS JOIN generate_series(0, 99) AS g;

CREATE TABLE IF NOT EXISTS regions (
    region varchar PRIMARY KEY,
    market varchar NOT NULL,
    manager varchar NOT NULL
);

INSERT INTO regions (region, market, manager)
VALUES
    ('us-east', 'North America', 'Avery'),
    ('us-west', 'North America', 'Jordan'),
    ('eu-west', 'Europe', 'Morgan')
ON CONFLICT (region) DO UPDATE
SET market = EXCLUDED.market,
    manager = EXCLUDED.manager;

CREATE TABLE IF NOT EXISTS daily_targets (
    region varchar NOT NULL REFERENCES regions(region),
    day date NOT NULL,
    target double precision NOT NULL,
    PRIMARY KEY (region, day)
);

INSERT INTO daily_targets (region, day, target)
SELECT r.region,
       DATE '2024-01-01' + g,
       (g * 1.5) + 10.0
FROM regions AS r
CROSS JOIN generate_series(0, 99) AS g
WHERE true
ON CONFLICT (region, day) DO UPDATE
SET target = EXCLUDED.target;

-- Deliberately NOT configured for caching in scent.properties (T16 opt-in check)
CREATE TABLE IF NOT EXISTS notes (
    id int PRIMARY KEY,
    payload varchar NOT NULL
);

INSERT INTO notes (id, payload)
VALUES (1, 'hello'), (2, 'world')
ON CONFLICT (id) DO UPDATE
SET payload = EXCLUDED.payload;

CREATE TABLE IF NOT EXISTS tenant_transactions (
    id BIGINT PRIMARY KEY,
    tenant_id INTEGER NOT NULL,
    category VARCHAR NOT NULL,
    subcategory VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    event_date DATE NOT NULL,
    event_timestamp TIMESTAMP(3) NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    quantity INTEGER NOT NULL,
    is_active BOOLEAN NOT NULL,
    optional_note VARCHAR
    );

INSERT INTO tenant_transactions (
    id,
    tenant_id,
    category,
    subcategory,
    status,
    event_date,
    event_timestamp,
    amount,
    score,
    quantity,
    is_active,
    optional_note
)
SELECT
    g::BIGINT,
    (g % 100) + 1,
    CASE (g % 5)
        WHEN 0 THEN 'Electronics'
        WHEN 1 THEN 'Clothing'
        WHEN 2 THEN 'Food'
        WHEN 3 THEN 'Books'
        ELSE 'Home'
        END,
    CASE (g % 4)
        WHEN 0 THEN 'Premium'
        WHEN 1 THEN 'Standard'
        WHEN 2 THEN 'Budget'
        ELSE 'Clearance'
        END,
    CASE (g % 4)
        WHEN 0 THEN 'COMPLETED'
        WHEN 1 THEN 'PENDING'
        WHEN 2 THEN 'FAILED'
        ELSE 'CANCELLED'
        END,
    DATE '2023-01-01' + (g % 730)::INTEGER,
    TIMESTAMP '2023-01-01 00:00:00'
        + (g % 63072000) * INTERVAL '1 second',
    ((g % 100000)::NUMERIC / 100.0)::NUMERIC(12, 2),
    ((g % 10000)::DOUBLE PRECISION) / 100.0,
    (g % 50) + 1,
    (g % 3) <> 0,
    CASE
    WHEN g % 10 = 0 THEN NULL
    ELSE 'Note-' || (g % 500)::VARCHAR
END
FROM generate_series(1, 100000) AS series(g)
ON CONFLICT (id) DO UPDATE
                        SET tenant_id = EXCLUDED.tenant_id,
                        category = EXCLUDED.category,
                        subcategory = EXCLUDED.subcategory,
                        status = EXCLUDED.status,
                        event_date = EXCLUDED.event_date,
                        event_timestamp = EXCLUDED.event_timestamp,
                        amount = EXCLUDED.amount,
                        score = EXCLUDED.score,
                        quantity = EXCLUDED.quantity,
                        is_active = EXCLUDED.is_active,
                        optional_note = EXCLUDED.optional_note;

CREATE TABLE IF NOT EXISTS product_catalog (
                                              product_id INTEGER PRIMARY KEY,
                                              category VARCHAR NOT NULL,
                                              subcategory VARCHAR NOT NULL,
                                              product_name VARCHAR NOT NULL,
                                              unit_price NUMERIC(10, 2) NOT NULL,
    supplier_rating DOUBLE PRECISION,
    stock_quantity INTEGER NOT NULL,
    launch_date DATE NOT NULL,
    is_available BOOLEAN NOT NULL
    );


INSERT INTO product_catalog (
    product_id,
    category,
    subcategory,
    product_name,
    unit_price,
    supplier_rating,
    stock_quantity,
    launch_date,
    is_available
)
SELECT
    g,
    CASE (g % 5)
        WHEN 0 THEN 'Electronics'
        WHEN 1 THEN 'Clothing'
        WHEN 2 THEN 'Food'
        WHEN 3 THEN 'Books'
        ELSE 'Home'
        END,
    CASE (g % 4)
        WHEN 0 THEN 'Premium'
        WHEN 1 THEN 'Standard'
        WHEN 2 THEN 'Budget'
        ELSE 'Clearance'
        END,
    'Product-' || g,
    (10 + (g % 9900) * 1.25)::NUMERIC(10, 2),
    CASE
        WHEN g % 10 = 0 THEN NULL
        ELSE ((g % 50) + 50)::DOUBLE PRECISION / 10.0
END,
    (g * 17) % 500,
    DATE '2022-01-01' + (g % 1000),
    (g % 5) <> 0
FROM generate_series(1, 1000) AS series(g)
ON CONFLICT (product_id) DO UPDATE
                                   SET category = EXCLUDED.category,
                                   subcategory = EXCLUDED.subcategory,
                                   product_name = EXCLUDED.product_name,
                                   unit_price = EXCLUDED.unit_price,
                                   supplier_rating = EXCLUDED.supplier_rating,
                                   stock_quantity = EXCLUDED.stock_quantity,
                                   launch_date = EXCLUDED.launch_date,
                                   is_available = EXCLUDED.is_available;
