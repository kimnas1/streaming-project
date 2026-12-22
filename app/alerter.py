"""Real-time alerting with Quix Streams: Kafka `trades` -> Kafka `alerts`.

Runs as a consumer group, so it scales horizontally:
    docker compose up -d --scale alerter=3
Each replica gets a share of the `trades` partitions; window state is kept in
RocksDB and backed up to a Kafka changelog topic, so it survives rebalances.

Processing is exactly-once: produced alerts and consumed offsets are committed
in one Kafka transaction.

Two detectors:
  * whale_trade  - a single trade with notional >= WHALE_USD (stateless)
  * price_move   - |close - open| / open >= MOVE_PCT within a WINDOW_S
                   tumbling event-time window per exchange:symbol (stateful)
"""

import logging
import os
import socket
from datetime import timedelta

from quixstreams import Application
from quixstreams.dataframe.windows import Count, Earliest, Latest, Max, Min

from common import BOOTSTRAP, TOPIC_ALERTS, TOPIC_TRADES

WHALE_USD = float(os.getenv("WHALE_USD", "100000"))
MOVE_PCT = float(os.getenv("MOVE_PCT", "0.25"))
WINDOW_S = int(os.getenv("WINDOW_S", "30"))
INSTANCE = socket.gethostname()

log = logging.getLogger("alerter")

app = Application(
    broker_address=BOOTSTRAP,
    consumer_group="alerter",
    auto_offset_reset="latest",
    state_dir="/tmp/quix-state",
    commit_interval=1.0,  # also makes the consumer-group lag in the UI meaningful
    processing_guarantee="exactly-once",  # Kafka transactions: alerts and offsets commit atomically
    consumer_extra_config={"client.id": INSTANCE},  # shown in the UI per replica
)
trades = app.topic(TOPIC_TRADES, key_deserializer="str", value_deserializer="json")
alerts = app.topic(TOPIC_ALERTS, key_serializer="str", value_serializer="json")

sdf = app.dataframe(trades)

# --- 1. whale trades (stateless filter) ---------------------------------------
whales = sdf.filter(lambda t: t["price"] * t["size"] >= WHALE_USD).apply(
    lambda t: {
        "type": "whale_trade",
        "exchange": t["exchange"],
        "symbol": t["symbol"],
        "ts": t["ts"],
        "price": t["price"],
        "notional": round(t["price"] * t["size"], 2),
        "side": t["side"],
        "message": f"{t['side'].upper()} {t['size']:g} @ {t['price']:g} "
        f"(${t['price'] * t['size']:,.0f})",
        "instance": INSTANCE,
    }
)
whales.to_topic(alerts)


# --- 2. fast price moves (stateful tumbling window) ---------------------------
def move_alert(w: dict, key: str, timestamp: int, headers):
    if not w["open"]:
        return None
    pct = (w["close"] - w["open"]) / w["open"] * 100
    if abs(pct) < MOVE_PCT:
        return None
    exchange, symbol = key.split(":", 1)
    return {
        "type": "price_move",
        "exchange": exchange,
        "symbol": symbol,
        "ts": w["end"],
        "price": w["close"],
        "pct": round(pct, 3),
        "message": f"{pct:+.2f}% in {WINDOW_S}s ({w['open']:g} -> {w['close']:g}, "
        f"range {w['low']:g}-{w['high']:g}, {w['trades']} trades)",
        "instance": INSTANCE,
    }


moves = (
    sdf.tumbling_window(timedelta(seconds=WINDOW_S), grace_ms=timedelta(seconds=2))
    .agg(
        open=Earliest("price"),  # by event timestamp, so late arrivals cannot become the close
        close=Latest("price"),
        high=Max("price"),
        low=Min("price"),
        trades=Count(),
    )
    .final()
    .apply(move_alert, metadata=True)
    .filter(lambda a: a is not None)
)
moves.to_topic(alerts)

if __name__ == "__main__":
    log.info("alerter %s: whale>=$%.0f, move>=%.2f%%/%ss", INSTANCE, WHALE_USD, MOVE_PCT, WINDOW_S)
    app.run()
