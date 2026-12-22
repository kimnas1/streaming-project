"""Shared settings and helpers for all Python services."""

import json
import logging
import os
from datetime import datetime

from confluent_kafka import Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")

TOPIC_TRADES = "trades"
TOPIC_CANDLES = "candles"
TOPIC_SPREADS = "spreads"
TOPIC_ALERTS = "alerts"

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)


def make_producer(**extra) -> Producer:
    conf = {
        "bootstrap.servers": BOOTSTRAP,
        "linger.ms": 20,
        "compression.type": "lz4",
        "enable.idempotence": True,
    }
    conf.update(extra)
    return Producer(conf)


def iso_to_ms(ts: str) -> int:
    return int(datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp() * 1000)


def trade(exchange: str, symbol: str, price: float, size: float, side: str, ts_ms: int) -> dict:
    """Normalized trade event, the single schema of the `trades` topic."""
    return {
        "exchange": exchange,
        "symbol": symbol,
        "price": float(price),
        "size": float(size),
        "side": side,
        "ts": int(ts_ms),
    }


log = logging.getLogger("producer")


def on_delivery(err, msg) -> None:
    if err is not None:
        log.warning("delivery to %s failed: %s", msg.topic(), err)


def send_trade(producer: Producer, t: dict) -> None:
    # key = exchange:symbol -> per-instrument ordering inside one partition
    while True:
        try:
            producer.produce(
                TOPIC_TRADES,
                key=f"{t['exchange']}:{t['symbol']}",
                value=json.dumps(t),
                timestamp=t["ts"],  # Kafka record time = event time
                on_delivery=on_delivery,
            )
            break
        except BufferError:
            # local queue is full (broker slow or restarting): wait for deliveries, then retry
            producer.poll(0.5)
    producer.poll(0)
