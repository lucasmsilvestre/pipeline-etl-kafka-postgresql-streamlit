CREATE TABLE IF NOT EXISTS stock_quotes (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    price NUMERIC(12, 4) NOT NULL,
    currency VARCHAR(5) NOT NULL,
    timestamp_epoch BIGINT NOT NULL,
    inserted_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (symbol, timestamp_epoch)
);
