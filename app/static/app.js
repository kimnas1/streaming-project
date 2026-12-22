const LC = LightweightCharts;
const TZ = -new Date().getTimezoneOffset() * 60; // charts show UTC; shift to local time
const $ = (id) => document.getElementById(id);
const fmt = (n, d = 0) => (n == null ? "–" : Number(n).toLocaleString(undefined, { maximumFractionDigits: d, minimumFractionDigits: d }));
const t = (ms) => Math.floor(ms / 1000) + TZ;
const SYNTHETIC = /^(SIM|LOAD)\d/;

const state = {
  symbol: localGet("symbol") || "BTC-USD",
  exchange: localGet("exchange") || "binance",
  instruments: [],
  candles: new Map(), // start -> candle (selected instrument)
  spreads: new Map(), // start -> spread (selected symbol)
  alerts: [],
  dirty: false,
};

function localGet(k) { try { return localStorage.getItem(k); } catch { return null; } }
function localSet(k, v) { try { localStorage.setItem(k, v); } catch {} }

// ---- charts ---------------------------------------------------------------------
const base = {
  autoSize: true,
  layout: { background: { color: "transparent" }, textColor: "#8a93a6", fontFamily: "system-ui" },
  grid: { vertLines: { color: "#1a2130" }, horzLines: { color: "#1a2130" } },
  rightPriceScale: { borderColor: "#222a38" },
  timeScale: { borderColor: "#222a38", timeVisible: true, secondsVisible: true },
  crosshair: { mode: LC.CrosshairMode.Normal },
};

const chart = LC.createChart($("chart"), base);
const candleSeries = chart.addCandlestickSeries({
  upColor: "#26a69a", downColor: "#ef5350", borderVisible: false,
  wickUpColor: "#26a69a", wickDownColor: "#ef5350",
});
const volSeries = chart.addHistogramSeries({ priceScaleId: "", priceFormat: { type: "volume" } });
chart.priceScale("").applyOptions({ scaleMargins: { top: 0.82, bottom: 0 } });
const vwapSeries = chart.addLineSeries({ color: "#f5a524", lineWidth: 1, priceLineVisible: false, lastValueVisible: false, title: "VWAP" });

const spreadChart = LC.createChart($("spread-chart"), base);
const spreadSeries = spreadChart.addHistogramSeries({ color: "#6aa8ff", priceFormat: { type: "custom", formatter: (v) => v.toFixed(1) + " bps" } });

const tpChart = LC.createChart($("tp-chart"), base);
const ingestLine = tpChart.addLineSeries({ color: "#6aa8ff", lineWidth: 2, priceLineVisible: false });
const sparkLine = tpChart.addLineSeries({ color: "#26a69a", lineWidth: 2, priceLineVisible: false });

function precisionFor(price) {
  return price >= 1000 ? 2 : price >= 1 ? 3 : 5;
}

function redraw() {
  if (!state.dirty) return;
  state.dirty = false;
  const cs = [...state.candles.values()].sort((a, b) => a.start - b.start);
  if (cs.length) {
    const p = precisionFor(cs[cs.length - 1].close);
    candleSeries.applyOptions({ priceFormat: { type: "price", precision: p, minMove: 10 ** -p } });
    vwapSeries.applyOptions({ priceFormat: { type: "price", precision: p, minMove: 10 ** -p } });
  }
  candleSeries.setData(cs.map((c) => ({ time: t(c.start), open: c.open, high: c.high, low: c.low, close: c.close })));
  volSeries.setData(cs.map((c) => ({ time: t(c.start), value: c.volume, color: c.close >= c.open ? "#26a69a55" : "#ef535055" })));
  vwapSeries.setData(cs.map((c) => ({ time: t(c.start), value: c.vwap })));

  const ss = [...state.spreads.values()].sort((a, b) => a.start - b.start);
  spreadSeries.setData(ss.map((s) => ({ time: t(s.start), value: s.spread_bps })));
  const lastS = ss[ss.length - 1];
  $("spread-now").textContent = lastS
    ? `now ${lastS.spread_bps.toFixed(1)} bps · ` + ["binance", "coinbase", "kraken"].filter((e) => lastS[e] != null).map((e) => `${e} ${fmt(lastS[e], 2)}`).join(" · ")
    : SYNTHETIC.test(state.symbol) ? "synthetic instrument — single venue, no spread" : "waiting for at least two venues…";

  renderQuote(cs);
}
setInterval(redraw, 400);

function renderQuote(cs) {
  if (!cs.length) { $("quote").innerHTML = '<span class="hint">waiting for data…</span>'; return; }
  const last = cs[cs.length - 1];
  const ref = cs.find((c) => c.start >= last.start - 5 * 60 * 1000) || cs[0];
  const chg = ((last.close - ref.open) / ref.open) * 100;
  const p = precisionFor(last.close);
  $("quote").innerHTML = `${fmt(last.close, p)} <span class="chg ${chg >= 0 ? "up" : "down"}">${chg >= 0 ? "+" : ""}${chg.toFixed(2)}% 5m</span>
    <span class="hint">${fmt(last.trades)} trades / 10s</span>`;
}

// ---- instrument selection -------------------------------------------------------
async function loadInstruments() {
  state.instruments = await (await fetch("/api/instruments")).json();
  const symbols = [...new Set(state.instruments.map((i) => i.symbol))].sort((a, b) => (SYNTHETIC.test(a) - SYNTHETIC.test(b)) || a.localeCompare(b));
  const sel = $("symbol");
  if (sel.options.length !== symbols.length) {
    sel.innerHTML = symbols.map((s) => `<option>${s}</option>`).join("");
  }
  if (symbols.length && !symbols.includes(state.symbol)) state.symbol = symbols[0];
  sel.value = state.symbol;
  renderExchanges();
}

function renderExchanges() {
  const exs = state.instruments.filter((i) => i.symbol === state.symbol).map((i) => i.exchange);
  if (exs.length && !exs.includes(state.exchange)) { select(state.symbol, exs[0]); return; }
  $("exchanges").innerHTML = exs.map((e) => `<button class="${e === state.exchange ? "on" : ""}" data-ex="${e}">${e}</button>`).join("");
}

async function select(symbol, exchange) {
  const symbolChanged = symbol !== state.symbol;
  state.symbol = symbol; state.exchange = exchange;
  localSet("symbol", symbol); localSet("exchange", exchange);
  $("symbol").value = symbol;
  renderExchanges();
  const [cs, ss] = await Promise.all([
    fetch(`/api/candles?exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}`).then((r) => r.json()),
    fetch(`/api/spreads?symbol=${encodeURIComponent(symbol)}`).then((r) => r.json()),
  ]);
  state.candles = new Map(cs.map((c) => [c.start, c]));
  state.spreads = new Map(ss.map((s) => [s.start, s]));
  state.dirty = true;
  redraw();
  chart.timeScale().fitContent();
  if (symbolChanged) spreadChart.timeScale().fitContent();
}

$("symbol").addEventListener("change", (e) => {
  const exs = state.instruments.filter((i) => i.symbol === e.target.value).map((i) => i.exchange);
  select(e.target.value, exs.includes(state.exchange) ? state.exchange : exs[0]);
});
$("exchanges").addEventListener("click", (e) => {
  if (e.target.dataset.ex) select(state.symbol, e.target.dataset.ex);
});

// ---- alerts -----------------------------------------------------------------------
function alertItem(a, fresh) {
  const time = new Date(a.ts).toLocaleTimeString();
  const pct = a.pct != null ? `<span class="${a.pct >= 0 ? "up" : "down"}">${a.pct >= 0 ? "▲" : "▼"}</span> ` : "";
  return `<li class="${fresh ? "fresh" : ""}" data-sym="${a.symbol}" data-ex="${a.exchange}">
    <div class="a-top"><span class="a-sym">${pct}${a.symbol} <span class="hint">${a.exchange}</span></span><span class="badge ${a.type}">${a.type.replace("_", " ")}</span></div>
    <div class="a-msg">${a.message}</div>
    <div class="a-meta">${time} · detected by ${String(a.instance).slice(0, 12)}</div></li>`;
}
function renderAlerts() {
  $("alerts").innerHTML = state.alerts.length ? state.alerts.slice(0, 150).map((a) => alertItem(a)).join("") : '<li class="empty">No alerts yet. Whale trades and fast price moves show up here.</li>';
  $("alert-count").textContent = state.alerts.length;
}
function addAlert(a) {
  state.alerts.unshift(a);
  if (state.alerts.length > 200) state.alerts.pop();
  const ul = $("alerts");
  if (ul.querySelector(".empty")) ul.innerHTML = "";
  ul.insertAdjacentHTML("afterbegin", alertItem(a, true));
  if (ul.children.length > 150) ul.lastElementChild.remove();
  $("alert-count").textContent = state.alerts.length;
}
$("alerts").addEventListener("click", (e) => {
  const li = e.target.closest("li[data-sym]");
  if (li) select(li.dataset.sym, li.dataset.ex);
});

// ---- metrics ------------------------------------------------------------------------
const OWNER_COLORS = ["#6aa8ff33", "#26a69a33", "#f5a52433", "#b9a6ff33", "#ef535033", "#4dd0e133"];
let tpLast = 0;

function renderMetrics(m, live = true) {
  $("k-ingest").textContent = fmt(m.ingest_rate);
  $("k-spark").textContent = `${m.spark.workers} · ${m.spark.cores}`;
  $("k-spark-sub").textContent = `workers · cores (${m.spark.cores_used} in use)`;
  $("k-spark-lag").textContent = fmt(m.spark.lag);
  $("k-spark-rate").textContent = `msgs behind · ${fmt(m.spark.rate)}/s processed`;
  $("k-alerter").textContent = m.alerter.members.length;
  $("k-alerter-lag").textContent = fmt(m.alerter.lag);
  $("k-parquet").textContent = fmt(m.spark.parquet_files);

  const owner = {};
  m.alerter.members.forEach((mem, i) => mem.partitions.forEach((p) => (owner[p] = { host: mem.host, color: OWNER_COLORS[i % OWNER_COLORS.length] })));
  const maxRate = Math.max(1, ...m.partitions.map((p) => p.rate));
  $("partitions").innerHTML = m.partitions.map((p) => `<tr>
      <td>trades-${p.p}</td>
      <td><span class="bar" style="width:${(p.rate / maxRate) * 80}px"></span>${fmt(p.rate)}/s</td>
      <td>${fmt(p.offset)}</td>
      <td>${owner[p.p] ? `<span class="owner" style="background:${owner[p.p].color}">${owner[p.p].host.slice(0, 12)}</span>` : '<span class="hint">unassigned</span>'}</td>
      <td>${fmt(p.alerter_lag)}</td>
      <td>${fmt(p.spark_lag)}</td></tr>`).join("");

  const time = t(m.t);
  if (time > tpLast) {
    tpLast = time;
    ingestLine.update({ time, value: m.ingest_rate });
    sparkLine.update({ time, value: m.spark.rate });
  }
}

// ---- live connection ------------------------------------------------------------------
let everConnected = false;

function connect() {
  const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  ws.onopen = () => {
    $("conn").className = "conn ok"; $("conn").querySelector(".label").textContent = "live";
    // after a reconnect, reload what was missed while the socket was down
    if (everConnected) {
      select(state.symbol, state.exchange).catch(() => {});
      fetch("/api/alerts").then((r) => r.json()).then((a) => { state.alerts = a; renderAlerts(); }).catch(() => {});
    }
    everConnected = true;
  };
  ws.onclose = () => {
    $("conn").className = "conn bad"; $("conn").querySelector(".label").textContent = "reconnecting…";
    setTimeout(connect, 2000);
  };
  ws.onmessage = (ev) => {
    const { type, data } = JSON.parse(ev.data);
    if (type === "candle" && data.symbol === state.symbol && data.exchange === state.exchange) {
      state.candles.set(data.start, data);
      if (state.candles.size > 360) state.candles.delete(Math.min(...state.candles.keys()));
      state.dirty = true;
    } else if (type === "spread" && data.symbol === state.symbol) {
      state.spreads.set(data.start, data);
      if (state.spreads.size > 360) state.spreads.delete(Math.min(...state.spreads.keys()));
      state.dirty = true;
    } else if (type === "alert") {
      addAlert(data);
    } else if (type === "metrics") {
      renderMetrics(data);
    }
  };
}

(async function init() {
  await loadInstruments().catch(() => {});
  await select(state.symbol, state.exchange).catch(() => {});
  state.alerts = await fetch("/api/alerts").then((r) => r.json()).catch(() => []);
  renderAlerts();
  const hist = await fetch("/api/metrics").then((r) => r.json()).catch(() => []);
  hist.forEach((m) => renderMetrics(m));
  tpChart.timeScale().fitContent();
  connect();
  setInterval(() => loadInstruments().catch(() => {}), 5000);
})();
