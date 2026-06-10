CREATE TABLE IF NOT EXISTS raw_stock_prices (
    id BIGSERIAL PRIMARY KEY,
    symbol VARCHAR(16) NOT NULL,
    price NUMERIC(12, 2) NOT NULL,
    event_time TIMESTAMP NOT NULL,
    ingested_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_raw_stock_prices_symbol_time
    ON raw_stock_prices (symbol, event_time DESC);

CREATE TABLE IF NOT EXISTS stock_analytics (
    id BIGSERIAL PRIMARY KEY,
    symbol VARCHAR(16) NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    moving_average NUMERIC(12, 4) NOT NULL,
    highest_price NUMERIC(12, 2) NOT NULL,
    lowest_price NUMERIC(12, 2) NOT NULL,
    opening_price NUMERIC(12, 2) NOT NULL,
    latest_price NUMERIC(12, 2) NOT NULL,
    price_trend VARCHAR(16) NOT NULL,
    calculated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_stock_analytics_symbol_window
    ON stock_analytics (symbol, window_end DESC);

CREATE TABLE IF NOT EXISTS stock_latest_prices (
    symbol VARCHAR(16) PRIMARY KEY,
    price NUMERIC(12, 2) NOT NULL,
    event_time TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE OR REPLACE VIEW stock_dashboard AS
SELECT DISTINCT ON (symbol)
    symbol,
    opening_price,
    latest_price,
    price_trend,
    moving_average,
    highest_price,
    lowest_price,
    window_start,
    window_end,
    calculated_at
FROM stock_analytics
ORDER BY symbol, window_end DESC, calculated_at DESC;
