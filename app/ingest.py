"""Real-time trade ingestor: exchange WebSocket -> Kafka `trades`.

EXCHANGE=binance|coinbase|kraken, SYMBOLS=BTC,ETH,SOL
All exchanges are normalized to the same schema and symbol format (BTC-USD).
Binance quotes in USDT, which we treat as USD.
"""

import asyncio
import json
import logging
import os
import time

import websockets

from common import iso_to_ms, make_producer, send_trade, trade

EXCHANGE = os.getenv("EXCHANGE", "binance")
BASES = [s.strip().upper() for s in os.getenv("SYMBOLS", "BTC,ETH,SOL").split(",")]

log = logging.getLogger(f"ingest.{EXCHANGE}")


def binance():
    streams = "/".join(f"{b.lower()}usdt@trade" for b in BASES)
    url = f"wss://stream.binance.com:9443/stream?streams={streams}"

    def parse(msg):
        d = msg.get("data", {})
        if d.get("e") != "trade":
            return
        base = d["s"].removesuffix("USDT")
        # m=True: buyer is the maker, so the aggressor (taker) sold
        yield trade("binance", f"{base}-USD", d["p"], d["q"], "sell" if d["m"] else "buy", d["T"])

    return url, None, parse


def coinbase():
    url = "wss://ws-feed.exchange.coinbase.com"
    sub = {"type": "subscribe", "product_ids": [f"{b}-USD" for b in BASES], "channels": ["matches"]}

    def parse(msg):
        if msg.get("type") != "match":
            return
        # Coinbase reports the maker side; the aggressor (taker) is the opposite
        taker = "sell" if msg["side"] == "buy" else "buy"
        yield trade("coinbase", msg["product_id"], msg["price"], msg["size"], taker, iso_to_ms(msg["time"]))

    return url, sub, parse


def kraken():
    url = "wss://ws.kraken.com/v2"
    sub = {"method": "subscribe", "params": {"channel": "trade", "symbol": [f"{b}/USD" for b in BASES]}}

    def parse(msg):
        if msg.get("channel") != "trade":
            return
        for d in msg.get("data", []):
            yield trade("kraken", d["symbol"].replace("/", "-"), d["price"], d["qty"], d["side"], iso_to_ms(d["timestamp"]))

    return url, sub, parse


async def run():
    url, sub, parse = {"binance": binance, "coinbase": coinbase, "kraken": kraken}[EXCHANGE]()
    producer = make_producer()
    sent, last_report, backoff = 0, time.monotonic(), 1

    while True:
        try:
            async with websockets.connect(url, open_timeout=15, ping_interval=20) as ws:
                if sub:
                    await ws.send(json.dumps(sub))
                log.info("connected to %s, symbols=%s", url, BASES)
                backoff = 1
                async for raw in ws:
                    for t in parse(json.loads(raw)):
                        send_trade(producer, t)
                        sent += 1
                    now = time.monotonic()
                    if now - last_report >= 10:
                        log.info("%.1f trades/s", sent / (now - last_report))
                        sent, last_report = 0, now
        except Exception as e:  # noqa: BLE001 - reconnect on any network/protocol error
            log.warning("connection lost (%r), reconnecting in %ss", e, backoff)
            producer.flush(5)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


if __name__ == "__main__":
    asyncio.run(run())
