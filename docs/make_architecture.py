# Renders the system diagram used in the README (run once per language: en or ru)
import sys
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

LANG = sys.argv[1] if len(sys.argv) > 1 else "en"
TEXT = {
    "en": {"binance": "Binance\nWebSocket", "coinbase": "Coinbase\nWebSocket", "kraken": "Kraken\nWebSocket",
           "sim": "Trade simulators\n200 trades/s and\n4000 trades/s (load test)",
           "trades": "Kafka\ntopic trades\n6 partitions,\nkey: exchange\nand instrument",
           "spark": "Spark Structured\nStreaming\nmaster and N workers",
           "alerter": "Quix Streams\nalerting service\nN replicas in one\nconsumer group",
           "candles": "topic candles\n10-second candles", "spreads": "topic spreads\ncross-exchange spread",
           "parquet": "Parquet\n1-minute candles", "alerts": "topic alerts\nalerts",
           "web": "FastAPI\nweb server", "ui": "Dashboard\nin the browser",
           "ingest": "ingestion services", "compose": "all services run in Docker Compose",
           "title": "System overview", "file": "architecture.png"},
    "ru": {"binance": "Binance\nWebSocket", "coinbase": "Coinbase\nWebSocket", "kraken": "Kraken\nWebSocket",
           "sim": "Симуляторы сделок\n200 сделок/с и 4000\nсделок/с (нагрузка)",
           "trades": "Kafka\nтопик trades\n6 партиций,\nключ: биржа\nи инструмент",
           "spark": "Spark Structured\nStreaming\nмастер и N\nрабочих узлов",
           "alerter": "Quix Streams\nсервис оповещений\nN реплик в одной\nгруппе потребителей",
           "candles": "топик candles\nсвечи за 10 секунд", "spreads": "топик spreads\nспред между биржами",
           "parquet": "Parquet\nминутные свечи", "alerts": "топик alerts\nоповещения",
           "web": "Веб-сервер\nFastAPI", "ui": "Веб-панель\nв браузере",
           "ingest": "сервисы приёма", "compose": "все сервисы запускаются в Docker Compose",
           "title": "Схема системы", "file": "architecture_ru.png"},
}[LANG]
BLUES = ["#CFE0FC", "#A4BFF8", "#2E4A87"]
GREY, PINK, GREEN, YELLOW = "#EEEEEE", "#F2C9CA", "#CDE3C6", "#FFF2B3"

plt.style.use("seaborn-v0_8-white")
fig, ax = plt.subplots(figsize=(15, 6.4))
ax.axis("off")
ax.set_xlim(0, 15)
ax.set_ylim(0.6, 7)


def box(x, y, width, height, text, colour):
    ax.add_patch(FancyBboxPatch((x, y), width, height, boxstyle="round,pad=0.05,rounding_size=0.15",
                                facecolor=colour, edgecolor="black", linewidth=0.8))
    ax.text(x + width / 2, y + height / 2, text, ha="center", va="center", fontsize=8.5)


def arrow(x1, y1, x2, y2):
    ax.annotate("", (x2, y2), (x1, y1), arrowprops=dict(arrowstyle="->", linewidth=1.1))


# sources
for y, key in ((5.6, "binance"), (4.4, "coinbase"), (3.2, "kraken")):
    box(0.1, y, 1.9, 0.85, TEXT[key], GREY)
box(0.1, 1.55, 1.9, 1.0, TEXT["sim"], GREEN)
ax.text(1.05, 6.65, TEXT["ingest"], ha="center", fontsize=8.5, style="italic")

# Kafka and processing
box(2.8, 2.6, 2.2, 3.0, TEXT["trades"], YELLOW)
box(5.8, 4.3, 2.5, 1.5, TEXT["spark"], BLUES[0])
box(5.8, 1.5, 2.5, 1.5, TEXT["alerter"], PINK)

# outputs
box(9.1, 5.65, 2.4, 0.85, TEXT["candles"], YELLOW)
box(9.1, 4.55, 2.4, 0.85, TEXT["spreads"], YELLOW)
box(9.1, 3.45, 2.4, 0.85, TEXT["parquet"], GREY)
box(9.1, 1.8, 2.4, 0.85, TEXT["alerts"], YELLOW)

# web
box(12.4, 3.75, 2.3, 1.1, TEXT["web"], BLUES[1])
box(12.4, 1.75, 2.3, 1.1, TEXT["ui"], BLUES[1])

for y in (6.02, 4.82, 3.62, 2.12):
    arrow(2.0, y, 2.8, min(max(y, 2.9), 5.3))
arrow(5.0, 4.6, 5.8, 5.05)
arrow(5.0, 3.4, 5.8, 2.25)
arrow(8.3, 5.3, 9.1, 6.07)
arrow(8.3, 5.05, 9.1, 4.97)
arrow(8.3, 4.6, 9.1, 3.87)
arrow(8.3, 2.25, 9.1, 2.22)
arrow(11.5, 6.07, 12.4, 4.6)
arrow(11.5, 4.97, 12.4, 4.3)
arrow(11.5, 2.22, 12.4, 3.95)
arrow(13.55, 3.75, 13.55, 2.85)

ax.text(7.5, 0.85, TEXT["compose"], ha="center", fontsize=8.5, style="italic", color="#555555")
ax.set_title(TEXT["title"])
fig.savefig(Path(__file__).parent / TEXT["file"], dpi=150, bbox_inches="tight")
