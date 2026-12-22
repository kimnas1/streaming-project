"""Web UI backend: Kafka result topics -> WebSocket -> browser dashboard.

* consumes `candles`, `spreads`, `alerts` and keeps a short in-memory history
* every 2s collects pipeline metrics: ingest rate per partition, alerter
  consumer-group members/lag, Spark progress (from its checkpoint) and the
  Spark cluster size
* serves the single-page dashboard from ./static
"""

import asyncio
import glob
import json
import logging
import os
import threading
import time
import uuid
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.request import urlopen

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from common import BOOTSTRAP, TOPIC_ALERTS, TOPIC_CANDLES, TOPIC_SPREADS, TOPIC_TRADES

SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "http://spark-master:8080/json/")
DATA_DIR = os.getenv("DATA_DIR", "/data")
HISTORY = 360  # 10s candles -> 1 hour
STATIC = Path(__file__).parent / "static"

log = logging.getLogger("web")

candles: dict[tuple[str, str], dict[int, dict]] = defaultdict(dict)
spreads: dict[str, dict[int, dict]] = defaultdict(dict)
alerts: deque = deque(maxlen=200)
seen_alerts: set[tuple] = set()
metrics_history: deque = deque(maxlen=300)
clients: set[WebSocket] = set()
loop: asyncio.AbstractEventLoop | None = None
outbox: asyncio.Queue | None = None


def publish(msg: dict) -> None:
    if loop and outbox:
        loop.call_soon_threadsafe(outbox.put_nowait, msg)


def keep_last(series: dict[int, dict]) -> None:
    if len(series) > HISTORY:
        for k in sorted(series)[: len(series) - HISTORY]:
            del series[k]


# --- Kafka results consumer ----------------------------------------------------
def consume_results() -> None:
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"web-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC_CANDLES, TOPIC_SPREADS, TOPIC_ALERTS])
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        try:
            data = json.loads(msg.value())
        except ValueError:
            continue
        topic = msg.topic()
        if topic == TOPIC_CANDLES:
            series = candles[(data["exchange"], data["symbol"])]
            series[data["start"]] = data
            keep_last(series)
            publish({"type": "candle", "data": data})
        elif topic == TOPIC_SPREADS:
            series = spreads[data["symbol"]]
            series[data["start"]] = data
            keep_last(series)
            publish({"type": "spread", "data": data})
        else:
            # a consumer-group rejoin re-reads the topic from the start; skip alerts already seen
            key = (data["type"], data["exchange"], data["symbol"], data["ts"])
            if key in seen_alerts:
                continue
            seen_alerts.add(key)
            alerts.appendleft(data)
            publish({"type": "alert", "data": data})


# --- pipeline metrics ----------------------------------------------------------
def spark_checkpoint_offsets(query: str) -> dict[int, int]:
    """Kafka end offsets of the last micro-batch Spark has finished for `query`.

    Spark writes offsets/N before running batch N and commits/N after it succeeds,
    so the latest commit id says how far processing has really got.
    """
    root = f"{DATA_DIR}/checkpoints/{query}"
    done = [int(f.rsplit("/", 1)[-1]) for f in glob.glob(f"{root}/commits/*") if f.rsplit("/", 1)[-1].isdigit()]
    if not done:
        return {}
    try:
        lines = Path(f"{root}/offsets/{max(done)}").read_text().splitlines()
        return {int(p): o for p, o in json.loads(lines[2])[TOPIC_TRADES].items()}
    except (OSError, IndexError, KeyError, ValueError):
        return {}


def spark_cluster() -> dict:
    try:
        with urlopen(SPARK_MASTER_URL, timeout=2) as r:
            info = json.load(r)
        alive = [w for w in info.get("workers", []) if w.get("state") == "ALIVE"]
        return {
            "workers": len(alive),
            "cores": sum(w["cores"] for w in alive),
            "cores_used": sum(w["coresused"] for w in alive),
            "apps": len(info.get("activeapps", [])),
        }
    except Exception:  # noqa: BLE001
        return {"workers": 0, "cores": 0, "cores_used": 0, "apps": 0}


def collect_metrics() -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    probe = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "web-metrics"})
    prev_high: dict[int, int] = {}
    prev_spark: dict[int, int] = {}
    prev_t = time.monotonic()

    while True:
        time.sleep(2)
        try:
            parts = sorted(probe.list_topics(TOPIC_TRADES, timeout=5).topics[TOPIC_TRADES].partitions)
            high = {p: probe.get_watermark_offsets(TopicPartition(TOPIC_TRADES, p), timeout=5)[1] for p in parts}

            committed = {}
            res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions("alerter")])
            for tp in res["alerter"].result().topic_partitions:
                if tp.topic == TOPIC_TRADES and tp.offset >= 0:
                    committed[tp.partition] = tp.offset

            members = []
            desc = admin.describe_consumer_groups(["alerter"])["alerter"].result()
            for m in desc.members:
                owned = sorted(tp.partition for tp in m.assignment.topic_partitions if tp.topic == TOPIC_TRADES)
                members.append({"host": m.client_id, "partitions": owned})
            members.sort(key=lambda m: m["partitions"][:1] or [99])

            spark_off = spark_checkpoint_offsets("candles")

            now = time.monotonic()
            dt = now - prev_t
            rate = {p: max(0, high[p] - prev_high.get(p, high[p])) / dt for p in high}
            spark_rate = (
                sum(max(0, o - prev_spark.get(p, o)) for p, o in spark_off.items()) / dt if prev_spark else 0
            )
            prev_high, prev_spark, prev_t = high, spark_off, now

            m = {
                "t": int(time.time() * 1000),
                "ingest_rate": round(sum(rate.values()), 1),
                "partitions": [
                    {
                        "p": p,
                        "rate": round(rate[p], 1),
                        "offset": high[p],
                        "alerter_lag": high[p] - committed[p] if p in committed else None,
                        "spark_lag": max(0, high[p] - spark_off[p]) if p in spark_off else None,
                    }
                    for p in parts
                ],
                "alerter": {
                    "members": members,
                    "lag": sum(high[p] - committed[p] for p in committed),
                },
                "spark": {
                    **spark_cluster(),
                    "rate": round(spark_rate, 1),
                    "lag": sum(max(0, high[p] - o) for p, o in spark_off.items()),
                    "parquet_files": len(glob.glob(f"{DATA_DIR}/history/candles_1m/**/*.parquet", recursive=True)),
                },
            }
        except Exception as e:  # noqa: BLE001
            log.warning("metrics: %r", e)
            continue

        metrics_history.append(m)
        publish({"type": "metrics", "data": m})


# --- web app ---------------------------------------------------------------------
async def broadcaster() -> None:
    while True:
        msg = json.dumps(await outbox.get())
        dead = []
        for ws in list(clients):
            try:
                await ws.send_text(msg)
            except Exception:  # noqa: BLE001
                dead.append(ws)
        for ws in dead:
            clients.discard(ws)


@asynccontextmanager
async def lifespan(_: FastAPI):
    global loop, outbox
    loop, outbox = asyncio.get_running_loop(), asyncio.Queue()
    threading.Thread(target=consume_results, daemon=True).start()
    threading.Thread(target=collect_metrics, daemon=True).start()
    task = asyncio.create_task(broadcaster())
    yield
    task.cancel()


app = FastAPI(title="Crypto Stream Monitor", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/instruments")
def instruments():
    return sorted([{"exchange": e, "symbol": s} for e, s in list(candles)], key=lambda i: (i["symbol"], i["exchange"]))


@app.get("/api/candles")
def get_candles(exchange: str, symbol: str):
    series = dict(candles.get((exchange, symbol), {}))  # snapshot: the consumer thread trims it
    return [series[k] for k in sorted(series)]


@app.get("/api/spreads")
def get_spreads(symbol: str):
    series = dict(spreads.get(symbol, {}))
    return [series[k] for k in sorted(series)]


@app.get("/api/alerts")
def get_alerts():
    return list(alerts)


@app.get("/api/metrics")
def get_metrics():
    return list(metrics_history)


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        clients.discard(ws)
