import json
import os
import random
import signal
import time
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable


DEFAULT_BASE_PRICES = {
    "TCS": 3850.0,
    "INFY": 1480.0,
    "RELIANCE": 2920.0,
    "HDFCBANK": 1675.0,
    "WIPRO": 465.0,
}

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock-prices")
PRICE_INTERVAL_SECONDS = float(os.getenv("PRICE_INTERVAL_SECONDS", "1"))
SYMBOLS = [
    symbol.strip().upper()
    for symbol in os.getenv("SYMBOLS", ",".join(DEFAULT_BASE_PRICES)).split(",")
    if symbol.strip()
]

running = True


def stop_gracefully(signum, frame):
    global running
    running = False


def create_producer() -> KafkaProducer:
    last_error = None
    for attempt in range(1, 31):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                key_serializer=lambda key: key.encode("utf-8"),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                retries=5,
                linger_ms=50,
            )
        except NoBrokersAvailable as exc:
            last_error = exc
            print(f"Kafka is not ready yet; retrying ({attempt}/30)...", flush=True)
            time.sleep(2)

    raise RuntimeError("Could not connect to Kafka") from last_error


def next_price(symbol: str, current_price: float) -> float:
    base = DEFAULT_BASE_PRICES.get(symbol, current_price)
    volatility = max(base * 0.0015, 0.25)
    drift = random.uniform(-0.08, 0.08)
    shock = random.gauss(0, volatility)
    return round(max(current_price + drift + shock, 1.0), 2)


def make_event(symbol: str, price: float) -> dict:
    return {
        "symbol": symbol,
        "price": price,
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def send_event(producer: KafkaProducer, event: dict) -> None:
    future = producer.send(KAFKA_TOPIC, key=event["symbol"], value=event)
    try:
        future.get(timeout=10)
    except KafkaError as exc:
        print(f"Failed to send event to Kafka: {exc}", flush=True)
        raise


def main() -> None:
    if not SYMBOLS:
        raise ValueError("At least one stock symbol must be configured")

    signal.signal(signal.SIGTERM, stop_gracefully)
    signal.signal(signal.SIGINT, stop_gracefully)

    prices = {
        symbol: DEFAULT_BASE_PRICES.get(symbol, random.uniform(100.0, 5000.0))
        for symbol in SYMBOLS
    }
    producer = create_producer()
    print(
        f"Producing prices for {', '.join(SYMBOLS)} to "
        f"{KAFKA_BOOTSTRAP_SERVERS}/{KAFKA_TOPIC}",
        flush=True,
    )

    while running:
        for symbol in SYMBOLS:
            prices[symbol] = next_price(symbol, prices[symbol])
            event = make_event(symbol, prices[symbol])
            send_event(producer, event)
            print(json.dumps(event), flush=True)

        producer.flush()
        time.sleep(PRICE_INTERVAL_SECONDS)

    print("Stopping producer...", flush=True)
    producer.flush()
    producer.close()


if __name__ == "__main__":
    main()
