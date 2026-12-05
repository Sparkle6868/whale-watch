#!/usr/bin/env python3
"""
whale-watch: lightweight BTC large on-chain transfer monitor.

Data source: mempool.space public REST API. The monitor watches for new
blocks and scans every transaction in each block (the API's websocket
mempool-blocks feed carries only block summaries, no transactions, so
block scanning is the reliable trigger). Alerts therefore fire at first
confirmation, typically minutes after broadcast - in exchange for zero
missed transactions. Full block data already contains input prevouts and
output addresses, so classification needs no extra per-tx fetches except
for the dormant-wake-up age check.

Alert rules (all thresholds configurable via env):
  1. Exchange flow  - a single tx moving >= EXCHANGE_TX_BTC into or out of a
                      labeled exchange address.
  2. Whale move     - a single tx totalling >= LARGE_TX_BTC with no labeled
                      exchange on either side (unknown -> unknown).
  3. Hourly netflow - exchange inflows minus outflows over the last hour;
                      alerts when |net| >= NETFLOW_ALERT_BTC.
  4. Dormant wake   - a tx spending >= DORMANT_MIN_BTC whose largest input
                      has not moved for >= DORMANT_YEARS years.

Telegram credentials are read from the environment (see .env.example).
If TG_BOT_TOKEN / TG_CHAT_ID are missing, ~/.btctrace.env is consulted as a
fallback so this can share BTCTrace's bot without duplicating secrets
(BTCTRACE_TG_TOKEN / BTCTRACE_TG_CHAT_ID are accepted names there).
Secrets are never written to disk by this program.

Pure standard library - no third-party packages required.
"""

import asyncio
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone

# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------

def load_env_file(path):
    """Load KEY=VALUE lines from a file into os.environ (no override)."""
    try:
        with open(path) as f:
            for line in f:
                line = line.strip()
                if line.startswith("export "):
                    line = line[len("export "):].lstrip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))
    except FileNotFoundError:
        pass


load_env_file(os.path.expanduser("~/.whale.env"))
load_env_file(os.path.expanduser("~/.btctrace.env"))  # fallback for TG creds

# Fall back to BTCTrace's variable names so a shared bot works out of the box.
TG_BOT_TOKEN = os.environ.get("TG_BOT_TOKEN") or os.environ.get("BTCTRACE_TG_TOKEN", "")
TG_CHAT_ID = os.environ.get("TG_CHAT_ID") or os.environ.get("BTCTRACE_TG_CHAT_ID", "")

MEMPOOL_API = os.environ.get("MEMPOOL_API", "https://mempool.space/api")

LARGE_TX_BTC = float(os.environ.get("LARGE_TX_BTC", "1000"))
EXCHANGE_TX_BTC = float(os.environ.get("EXCHANGE_TX_BTC", "200"))
NETFLOW_ALERT_BTC = float(os.environ.get("NETFLOW_ALERT_BTC", "300"))
NETFLOW_MIN_TX_BTC = float(os.environ.get("NETFLOW_MIN_TX_BTC", "10"))
DORMANT_MIN_BTC = float(os.environ.get("DORMANT_MIN_BTC", "50"))
DORMANT_YEARS = float(os.environ.get("DORMANT_YEARS", "5"))
POLL_SECONDS = float(os.environ.get("POLL_SECONDS", "20"))

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LABELS_PATH = os.path.join(BASE_DIR, "labels.json")
STATE_PATH = os.path.join(BASE_DIR, "state.json")

SAT = 100_000_000
MIN_TRIGGER_BTC = min(LARGE_TX_BTC, EXCHANGE_TX_BTC, DORMANT_MIN_BTC)


def log(msg):
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"{ts} | {msg}", flush=True)


# --------------------------------------------------------------------------
# Labels
# --------------------------------------------------------------------------

def load_labels():
    """labels.json format: {"exchanges": {"<address>": "<ExchangeName>", ...}}"""
    try:
        with open(LABELS_PATH) as f:
            data = json.load(f)
        labels = data.get("exchanges", {})
        log(f"labels loaded: {len(labels)} exchange addresses")
        return labels
    except FileNotFoundError:
        log("labels.json not found - exchange-flow rules disabled")
        return {}
    except Exception as e:
        log(f"labels load error: {e}")
        return {}


# --------------------------------------------------------------------------
# Telegram
# --------------------------------------------------------------------------

def tg_send(text):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        log(f"[tg disabled] {text}")
        return
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
    payload = json.dumps({
        "chat_id": TG_CHAT_ID,
        "text": text,
        "disable_web_page_preview": True,
    }).encode()
    req = urllib.request.Request(url, data=payload,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            r.read()
    except Exception as e:
        log(f"telegram send failed: {e}")


# --------------------------------------------------------------------------
# mempool.space REST helpers (blocking urllib - run in executor)
# --------------------------------------------------------------------------

def fetch_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "whale-watch/1.1"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def fetch_text(url):
    req = urllib.request.Request(url, headers={"User-Agent": "whale-watch/1.1"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.read().decode().strip()


def fetch_tip_height():
    return int(fetch_text(f"{MEMPOOL_API}/blocks/tip/height"))


def fetch_block_hash(height):
    return fetch_text(f"{MEMPOOL_API}/block-height/{height}")


def fetch_block_txs(block_hash):
    """Yield every tx in a block, paging through the Esplora endpoint."""
    start = 0
    while True:
        page = fetch_json(f"{MEMPOOL_API}/block/{block_hash}/txs/{start}")
        if not page:
            return
        yield from page
        if len(page) < 25:
            return
        start += len(page)


def fetch_tx(txid):
    return fetch_json(f"{MEMPOOL_API}/tx/{txid}")


# --------------------------------------------------------------------------
# State (hourly netflow buckets + last scanned height, persisted)
# --------------------------------------------------------------------------

class State:
    def __init__(self):
        self.buckets = {}  # "YYYY-MM-DDTHH" -> {"in": btc, "out": btc, "n": int}
        self.last_netflow_hour = None
        self.last_height = None
        self.load()

    def load(self):
        try:
            with open(STATE_PATH) as f:
                d = json.load(f)
            self.buckets = d.get("buckets", {})
            self.last_netflow_hour = d.get("last_netflow_hour")
            self.last_height = d.get("last_height")
        except Exception:
            pass

    def save(self):
        keys = sorted(self.buckets)[-3:]
        self.buckets = {k: self.buckets[k] for k in keys}
        try:
            with open(STATE_PATH, "w") as f:
                json.dump({"buckets": self.buckets,
                           "last_netflow_hour": self.last_netflow_hour,
                           "last_height": self.last_height}, f)
        except Exception as e:
            log(f"state save error: {e}")

    @staticmethod
    def hour_key(ts=None):
        return datetime.fromtimestamp(ts or time.time(), timezone.utc).strftime("%Y-%m-%dT%H")

    def add_flow(self, in_btc, out_btc):
        k = self.hour_key()
        b = self.buckets.setdefault(k, {"in": 0.0, "out": 0.0, "n": 0})
        b["in"] += in_btc
        b["out"] += out_btc
        b["n"] += 1
        self.save()

    def maybe_alert_netflow(self):
        """At each new hour, evaluate the previous hour's net exchange flow."""
        now_h = self.hour_key()
        prev = None
        for k in sorted(self.buckets):
            if k < now_h:
                prev = k
        if prev is None or prev == self.last_netflow_hour:
            return
        self.last_netflow_hour = prev
        self.save()
        b = self.buckets.get(prev, {"in": 0.0, "out": 0.0, "n": 0})
        net = b["in"] - b["out"]
        if abs(net) >= NETFLOW_ALERT_BTC:
            direction = "净流入交易所 (潜在抛压)" if net > 0 else "净流出交易所 (提币囤币)"
            tg_send(
                f"🐋 鲸鱼监控 · 小时净流量\n"
                f"过去一小时交易所{direction}\n"
                f"净额 {net:+.1f} BTC | 流入 {b['in']:.1f} | 流出 {b['out']:.1f} | 大额笔数 {b['n']}"
            )
            log(f"netflow alert: {prev} net={net:+.1f} BTC")


# --------------------------------------------------------------------------
# Transaction classification (tx dicts come complete from block pages)
# --------------------------------------------------------------------------

async def classify_tx(tx, labels, state, loop):
    txid = tx.get("txid", "")
    total_out = sum(v.get("value", 0) for v in tx.get("vout", [])) / SAT
    total_in = sum((v.get("prevout") or {}).get("value", 0) for v in tx.get("vin", [])) / SAT

    in_by_ex, out_by_ex = {}, {}
    for v in tx.get("vout", []):
        addr = v.get("scriptpubkey_address")
        if addr in labels:
            in_by_ex[labels[addr]] = in_by_ex.get(labels[addr], 0) + v["value"] / SAT
    for v in tx.get("vin", []):
        prev = v.get("prevout") or {}
        addr = prev.get("scriptpubkey_address")
        if addr in labels:
            out_by_ex[labels[addr]] = out_by_ex.get(labels[addr], 0) + prev.get("value", 0) / SAT

    ex_in = sum(in_by_ex.values())
    ex_out = sum(out_by_ex.values())
    link = f"https://mempool.space/tx/{txid}"

    # hourly netflow aggregation (only meaningful, non-internal moves)
    if total_out >= NETFLOW_MIN_TX_BTC and (ex_in or ex_out):
        if set(in_by_ex) != set(out_by_ex) or abs(ex_in - ex_out) >= NETFLOW_MIN_TX_BTC:
            state.add_flow(ex_in, ex_out)

    # rule 1: exchange flow
    if ex_in >= EXCHANGE_TX_BTC or ex_out >= EXCHANGE_TX_BTC:
        if ex_in >= ex_out:
            names = ", ".join(f"{k} {v:.0f}" for k, v in in_by_ex.items() if v >= 10)
            tg_send(f"🚨 鲸鱼监控 · 大额流入交易所\n{ex_in:,.0f} BTC → {names}\n总交易额 {total_out:,.0f} BTC\n{link}")
        else:
            names = ", ".join(f"{k} {v:.0f}" for k, v in out_by_ex.items() if v >= 10)
            tg_send(f"🐋 鲸鱼监控 · 大额流出交易所\n{names} → 外部钱包 {ex_out:,.0f} BTC\n总交易额 {total_out:,.0f} BTC\n{link}")
        log(f"exchange flow alert {txid[:12]} in={ex_in:.0f} out={ex_out:.0f}")
        return

    # rule 2: whale move, no exchange involved
    if total_out >= LARGE_TX_BTC and not in_by_ex and not out_by_ex:
        tg_send(f"🚨 鲸鱼监控 · 巨额转账 (无交易所标签)\n{total_out:,.0f} BTC unknown → unknown\n{link}")
        log(f"whale move alert {txid[:12]} total={total_out:.0f}")
        return

    # rule 4: dormant wake-up (check the largest inputs only, bounds API calls)
    if total_in >= DORMANT_MIN_BTC:
        vins = sorted(tx.get("vin", []),
                      key=lambda v: (v.get("prevout") or {}).get("value", 0),
                      reverse=True)[:3]
        now = time.time()
        for v in vins:
            val = (v.get("prevout") or {}).get("value", 0) / SAT
            if val < DORMANT_MIN_BTC:
                continue
            try:
                prev_tx = await loop.run_in_executor(None, fetch_tx, v["txid"])
            except Exception:
                continue
            bt = (prev_tx.get("status") or {}).get("block_time")
            if not bt:
                continue
            age_years = (now - bt) / (365.25 * 86400)
            if age_years >= DORMANT_YEARS:
                tg_send(
                    f"💤 鲸鱼监控 · 沉睡地址苏醒\n"
                    f"一笔 {val:,.1f} BTC 的 UTXO 已沉睡 {age_years:.1f} 年，刚刚被花费\n"
                    f"整笔交易 {total_out:,.0f} BTC\n{link}"
                )
                log(f"dormant alert {txid[:12]} age={age_years:.1f}y val={val:.0f}")
                break


async def process_block(height, labels, state, loop):
    block_hash = await loop.run_in_executor(None, fetch_block_hash, height)

    def _scan():
        count = 0
        candidates = []
        for tx in fetch_block_txs(block_hash):
            count += 1
            total_out = sum(v.get("value", 0) for v in tx.get("vout", [])) / SAT
            total_in = sum((v.get("prevout") or {}).get("value", 0) for v in tx.get("vin", [])) / SAT
            if total_out >= MIN_TRIGGER_BTC or total_in >= DORMANT_MIN_BTC:
                candidates.append(tx)
        return count, candidates
    n, candidates = await loop.run_in_executor(None, _scan)
    for tx in candidates:
        await classify_tx(tx, labels, state, loop)
    log(f"block {height} scanned: {n} txs, {len(candidates)} candidates")


# --------------------------------------------------------------------------
# Main loop: poll chain tip, scan new blocks in order
# --------------------------------------------------------------------------

async def run():
    labels = load_labels()
    state = State()
    loop = asyncio.get_running_loop()

    if state.last_height is None:
        state.last_height = await loop.run_in_executor(None, fetch_tip_height)
        state.save()
    log(f"watching for new blocks from height {state.last_height} "
        f"(trigger >= {MIN_TRIGGER_BTC} BTC, exchange >= {EXCHANGE_TX_BTC}, "
        f"whale >= {LARGE_TX_BTC}, dormant >= {DORMANT_MIN_BTC}/{DORMANT_YEARS}y)")

    while True:
        try:
            tip = await loop.run_in_executor(None, fetch_tip_height)
            while state.last_height < tip:
                nxt = state.last_height + 1
                await process_block(nxt, labels, state, loop)
                state.last_height = nxt
                state.save()
            state.maybe_alert_netflow()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log(f"poll/scan error: {e} - retrying in 30s")
            await asyncio.sleep(30)
        await asyncio.sleep(POLL_SECONDS)


def main():
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        log("WARNING: TG_BOT_TOKEN/TG_CHAT_ID not set - alerts will be log-only")
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        sys.exit(0)


if __name__ == "__main__":
    main()
