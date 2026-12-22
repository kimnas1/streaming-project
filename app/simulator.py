"""Synthetic trade generator for load testing and offline demos.

Prices follow a geometric Brownian motion; occasionally a symbol gets a
sudden price shock so that the alerting pipeline has something to catch.

SIM_RATE        total trades per second
SIM_SYMBOLS     number of synthetic instruments (SIM0-USD, SIM1-USD, ...)
SIM_PREFIX      symbol prefix; the load-test instance uses LOAD so it never
                shares instruments with the always-on simulator
SIM_SHOCK_PROB  probability per second that one symbol jumps by +-3..6%
"""

import logging
import math
import os
import random
import socket
import time

from common import make_producer, send_trade, trade

RATE = float(os.getenv("SIM_RATE", "200"))
N_SYMBOLS = int(os.getenv("SIM_SYMBOLS", "10"))
SHOCK_PROB = float(os.getenv("SIM_SHOCK_PROB", "0.02"))
PREFIX = os.getenv("SIM_PREFIX", "SIM")
TICK = 0.1  # seconds

log = logging.getLogger("simulator")


def main():
    rnd = random.Random(socket.gethostname())
    symbols = [f"{PREFIX}{i}-USD" for i in range(N_SYMBOLS)]
    prices = {s: random.Random(s).uniform(10, 1000) for s in symbols}
    # 0.02%/s volatility regardless of SIM_RATE: scale the per-trade sigma
    vol = 0.0002 / math.sqrt(max(RATE / N_SYMBOLS, 1.0))

    producer = make_producer(**{"linger.ms": 50, "batch.size": 262144})
    log.info("producing %.0f trades/s over %d symbols", RATE, N_SYMBOLS)

    per_tick, carry, sent, last_report = RATE * TICK, 0.0, 0, time.monotonic()
    while True:
        started = time.monotonic()

        if rnd.random() < SHOCK_PROB * TICK:
            s = rnd.choice(symbols)
            jump = rnd.choice([-1, 1]) * rnd.uniform(0.03, 0.06)
            prices[s] *= 1 + jump
            log.info("shock %s %+.1f%%", s, jump * 100)

        carry += per_tick
        n, carry = int(carry), carry - int(carry)
        now_ms = int(time.time() * 1000)
        for _ in range(n):
            s = rnd.choice(symbols)
            prices[s] *= math.exp(rnd.gauss(0, vol))
            size = round(rnd.lognormvariate(0, 1.2), 4)
            send_trade(producer, trade(PREFIX.lower(), s, round(prices[s], 4), size, rnd.choice(["buy", "sell"]), now_ms))
        sent += n

        if started - last_report >= 10:
            log.info("%.0f trades/s", sent / (started - last_report))
            sent, last_report = 0, started
        time.sleep(max(0.0, TICK - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
