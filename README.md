# Real-Time Stock Market Analytics

Streaming demo pipeline:

```text
Stock Price Generator -> Kafka -> PySpark Structured Streaming -> PostgreSQL
```

Each generated event matches this shape:

```json
{
  "symbol": "TCS",
  "price": 3850,
  "timestamp": "2026-06-09 10:00:00"
}
```

The Spark job writes raw ticks and stateful sliding-window analytics to PostgreSQL:

- moving average
- highest price
- lowest price
- price trend detection: `UP`, `DOWN`, or `STABLE`

## Run

Start the full stack:

```powershell
docker compose up --build
```

The first analytics container start can take a little longer because Spark resolves the Kafka and PostgreSQL connector packages.

## Query Results

Latest dashboard rows:

```powershell
docker compose exec postgres psql -U stock -d stock_analytics -c "SELECT * FROM stock_dashboard ORDER BY symbol;"
```

Recent analytics:

```powershell
docker compose exec postgres psql -U stock -d stock_analytics -c "SELECT symbol, opening_price, latest_price, price_trend, moving_average, highest_price, lowest_price, calculated_at FROM stock_analytics ORDER BY calculated_at DESC LIMIT 20;"
```

Raw events:

```powershell
docker compose exec postgres psql -U stock -d stock_analytics -c "SELECT symbol, price, event_time FROM raw_stock_prices ORDER BY event_time DESC LIMIT 20;"
```

## Configuration

The Compose file sets practical defaults. Override them with environment variables if needed:

| Variable | Default | Used by |
| --- | --- | --- |
| `SYMBOLS` | `TCS,INFY,RELIANCE,HDFCBANK,WIPRO` | producer |
| `PRICE_INTERVAL_SECONDS` | `1` | producer |
| `KAFKA_TOPIC` | `stock-prices` | producer, analytics |
| `WINDOW_DURATION` | `1 minute` | analytics |
| `SLIDE_DURATION` | `10 seconds` | analytics |
| `TRIGGER_INTERVAL` | `10 seconds` | analytics |
| `WATERMARK_DELAY` | `2 minutes` | analytics |

## Tables

- `raw_stock_prices`: append-only source events.
- `stock_analytics`: append-only sliding-window analytics snapshots.
- `stock_latest_prices`: one latest price per symbol for quick current-price lookup.
- `stock_dashboard`: view over the latest analytics row per symbol.

## Stop

```powershell
docker compose down
```

Remove PostgreSQL and Spark checkpoint data:

```powershell
docker compose down -v
```
