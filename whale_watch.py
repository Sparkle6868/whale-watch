#!/usr/bin/env python3
"""
whale-watch: lightweight BTC large on-chain transfer monitor (v2).

Model: SILENT RECORDING + ON-DEMAND QUERY. The daemon sends no routine
alerts. It watches for new blocks, scans every transaction in each block
(the mempool.space websocket mempool-blocks feed carries only block
summaries, no transactions, so block scanning is the reliable trigger),
classifies significant transfers, enriches them, and stores them in a
local SQLite DB (events.db). Use whale_query.py to get a formatted report
for any time window.

The ONLY Telegram pushes that can ever occur are two "smoke alarm" rules:
  (a) a dormant UTXO of >= WW_ALARM_DORMANT_EXCHANGE_BTC (default 50 BTC,
      age >= DORMANT_YEARS) is spent and its outputs flow into a labeled
      exchange;
  (b) a single exchange inflow of >= WW_ALARM_INFLOW_BTC (default
      1000 BTC).
Everything else is record-only. Offline modes (--ingest-tx / --scan-range)
never push.

Classification (recording thresholds are deliberately low - recording is
silent):
  - exchange_in   tx sends >= EXCHANGE_REC_BTC to labeled exchange
                  addresses (potential sell pressure)
  - exchange_out  tx sends >= EXCHANGE_REC_BTC out of labeled exchange
                  addresses (withdrawal)
  - dormant       tx spends a UTXO of >= DORMANT_REC_BTC that slept
                  >= DORMANT_YEARS years; the record analyses where the
                  awakened coins went (exchange destination is flagged)
  - whale_unknown tx totalling >= WHALE_REC_BTC with no labeled exchange
                  on either side (record-only, never pushed)
  Same-exchange internal transfers are log-only and never recorded as
  in/out. Unknown -> unknown moves below the whale threshold are ignored.

Records older than RETENTION_DAYS are pruned daily.

Telegram credentials are read from the environment (see .env.example).
If TG_BOT_TOKEN / TG_CHAT_ID are missing, ~/.btctrace.env is consulted as
a fallback (BTCTRACE_TG_TOKEN / BTCTRACE_TG_CHAT_ID are accepted names).
Secrets are never written to disk by this program.

Pure standard library - no third-party packages required.
"""

import asyncio
import json
import os
import sqlite3
import sys
import time
import urllib.error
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

TG_BOT_TOKEN = os.environ.get("TG_BOT_TOKEN") or os.environ.get("BTCTRACE_TG_TOKEN", "")
TG_CHAT_ID = os.environ.get("TG_CHAT_ID") or os.environ.get("BTCTRACE_TG_CHAT_ID", "")
# Smoke-alarm push thresholds (the only two rules that may ever push).
ALARM_DORMANT_EXCHANGE_BTC = float(os.environ.get("WW_ALARM_DORMANT_EXCHANGE_BTC", "50"))
ALARM_INFLOW_BTC = float(os.environ.get("WW_ALARM_INFLOW_BTC", "1000"))
NO_PUSH = False  # forced True in offline modes

MEMPOOL_API = os.environ.get("MEMPOOL_API", "https://mempool.space/api")

EXCHANGE_REC_BTC = float(os.environ.get("EXCHANGE_REC_BTC", "10"))
DORMANT_REC_BTC = float(os.environ.get("DORMANT_REC_BTC", "20"))
DORMANT_YEARS = float(os.environ.get("DORMANT_YEARS", "5"))
WHALE_REC_BTC = float(os.environ.get("WHALE_REC_BTC", "500"))
RETENTION_DAYS = int(os.environ.get("RETENTION_DAYS", "90"))
POLL_SECONDS = float(os.environ.get("POLL_SECONDS", "20"))

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LABELS_PATH = os.path.join(BASE_DIR, "labels.json")
STATE_PATH = os.path.join(BASE_DIR, "state.json")
DB_PATH = os.environ.get("WW_DB_PATH", os.path.join(BASE_DIR, "events.db"))

SAT = 100_000_000
MIN_TRIGGER_BTC = min(EXCHANGE_REC_BTC, DORMANT_REC_BTC)


def log(msg):
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"{ts} | {msg}", flush=True)


# --------------------------------------------------------------------------
# Labels
# --------------------------------------------------------------------------

def load_labels():
    """Label shards: labels.json plus any labels-*.json next to it, each
    {"exchanges": {"<address>": "<ExchangeName>", ...}}. Merged in order;
    the split exists only because the expanded dataset exceeds the
    GitHub connector's single-push size limit."""
    import glob
    labels = {}
    paths = [LABELS_PATH] + sorted(
        p for p in glob.glob(os.path.join(BASE_DIR, "labels-*.json"))
        if p != LABELS_PATH)
    for path in paths:
        try:
            with open(path) as f:
                data = json.load(f)
            labels.update(data.get("exchanges", {}))
        except FileNotFoundError:
            continue
        except Exception as e:
            log(f"labels load error ({os.path.basename(path)}): {e}")
    if labels:
        log(f"labels loaded: {len(labels)} exchange addresses "
            f"from {len(paths)} shard(s)")
    else:
        log("no label shards found - exchange-flow rules disabled")
    return labels


# --------------------------------------------------------------------------
# Telegram (smoke-alarm pushes only)
# --------------------------------------------------------------------------

def tg_send(text):
    if NO_PUSH:
        log(f"[push suppressed - offline mode] {text}")
        return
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
    req = urllib.request.Request(url, headers={"User-Agent": "whale-watch/2.0"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def fetch_text(url):
    req = urllib.request.Request(url, headers={"User-Agent": "whale-watch/2.0"})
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
        try:
            page = fetch_json(f"{MEMPOOL_API}/block/{block_hash}/txs/{start}")
        except urllib.error.HTTPError as e:
            # Esplora answers 404/400 (not an empty page) when the start
            # index is out of range - which is exactly what happens after
            # the last full page when tx_count is a multiple of 25.
            if start > 0 and e.code in (400, 404):
                return
            raise
        if not page:
            return
        yield from page
        if len(page) < 25:
            return
        start += len(page)


def fetch_tx(txid):
    return fetch_json(f"{MEMPOOL_API}/tx/{txid}")


_price_cache = {"usd": None, "ts": 0.0}


def fetch_btc_price_usd():
    """BTC/USD from mempool.space, cached for 30 minutes."""
    now = time.time()
    if _price_cache["usd"] and now - _price_cache["ts"] < 1800:
        return _price_cache["usd"]
    try:
        data = fetch_json(f"{MEMPOOL_API}/v1/prices")
        _price_cache["usd"] = float(data["USD"])
        _price_cache["ts"] = now
    except Exception as e:
        log(f"price fetch failed: {e}")
    return _price_cache["usd"]


def fetch_address_info(addr):
    """{'tx_count': int, 'balance_btc': float} for one address, or None."""
    if not addr:
        return None
    try:
        data = fetch_json(f"{MEMPOOL_API}/address/{addr}")
        cs = data.get("chain_stats", {})
        ms = data.get("mempool_stats", {})
        tx_count = cs.get("tx_count", 0) + ms.get("tx_count", 0)
        balance = (cs.get("funded_txo_sum", 0) - cs.get("spent_txo_sum", 0)
                   + ms.get("funded_txo_sum", 0) - ms.get("spent_txo_sum", 0)) / SAT
        return {"tx_count": tx_count, "balance_btc": balance}
    except Exception:
        return None


# --------------------------------------------------------------------------
# Formatting / analysis helpers
# --------------------------------------------------------------------------

def short_addr(addr):
    if not addr:
        return "?"
    return addr if len(addr) <= 20 else f"{addr[:10]}…{addr[-8:]}"


def fmt_usd(btc, price):
    if not price:
        return ""
    usd = btc * price
    if usd >= 1_000_000:
        return f" ≈ ${usd / 1_000_000:.1f}M"
    return f" ≈ ${usd:,.0f}"


def tx_shape(tx):
    """Classify a tx as 归集 / 分发 / 整额迁移 / 普通 from its structure."""
    n_in, n_out = len(tx.get("vin", [])), len(tx.get("vout", []))
    if n_in >= 5 and n_out <= 2:
        return "归集"
    if n_in <= 2 and n_out >= 5:
        return "分发"
    total = sum(v.get("value", 0) for v in tx.get("vout", []))
    top = max((v.get("value", 0) for v in tx.get("vout", [])), default=0)
    if total and top / total >= 0.9 and n_out <= 3:
        return "整额迁移"
    return "普通"


def top_output(tx):
    """(address, value_btc) of the largest output, or (None, 0)."""
    best_addr, best_val = None, 0
    for v in tx.get("vout", []):
        if v.get("value", 0) > best_val:
            best_val = v["value"]
            best_addr = v.get("scriptpubkey_address")
    return best_addr, best_val / SAT


def split_flows(tx, labels):
    """Return (in_by_ex, out_by_ex): BTC per exchange on outputs / inputs."""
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
    return in_by_ex, out_by_ex


# --------------------------------------------------------------------------
# Event store (SQLite)
# --------------------------------------------------------------------------

def open_db(path):
    conn = sqlite3.connect(path)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts INTEGER NOT NULL,
            height INTEGER,
            txid TEXT UNIQUE NOT NULL,
            type TEXT NOT NULL,
            exchanges TEXT DEFAULT '',
            amount_btc REAL NOT NULL,
            usd_price REAL,
            amount_usd REAL,
            counterparty TEXT DEFAULT '',
            cp_label TEXT DEFAULT '',
            cp_new INTEGER,
            shape TEXT DEFAULT '',
            interpretation TEXT DEFAULT '',
            link TEXT DEFAULT ''
        )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_type ON events(type)")
    conn.commit()
    return conn


def record_event(conn, ev):
    cur = conn.execute(
        """INSERT OR IGNORE INTO events
           (ts, height, txid, type, exchanges, amount_btc, usd_price,
            amount_usd, counterparty, cp_label, cp_new, shape,
            interpretation, link)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (ev["ts"], ev["height"], ev["txid"], ev["type"], ev["exchanges"],
         ev["amount_btc"], ev["usd_price"], ev["amount_usd"],
         ev["counterparty"], ev["cp_label"], ev["cp_new"], ev["shape"],
         ev["interpretation"], ev["link"]))
    conn.commit()
    return cur.rowcount > 0


def prune_old(conn):
    cutoff = int(time.time()) - RETENTION_DAYS * 86400
    cur = conn.execute("DELETE FROM events WHERE ts < ?", (cutoff,))
    conn.commit()
    if cur.rowcount:
        log(f"pruned {cur.rowcount} events older than {RETENTION_DAYS} days")


# --------------------------------------------------------------------------
# State (last scanned height, persisted)
# --------------------------------------------------------------------------

class State:
    def __init__(self):
        self.last_height = None
        self.load()

    def load(self):
        try:
            with open(STATE_PATH) as f:
                self.last_height = json.load(f).get("last_height")
        except Exception:
            pass

    def save(self):
        try:
            with open(STATE_PATH, "w") as f:
                json.dump({"last_height": self.last_height}, f)
        except Exception as e:
            log(f"state save error: {e}")


# --------------------------------------------------------------------------
# Classification -> event dict (+ optional push message)
# --------------------------------------------------------------------------

async def check_dormant(tx, loop):
    """Return (value_btc, age_years) of the largest long-slept input, or None."""
    total_in = sum((v.get("prevout") or {}).get("value", 0) for v in tx.get("vin", [])) / SAT
    if total_in < DORMANT_REC_BTC:
        return None
    vins = sorted(tx.get("vin", []),
                  key=lambda v: (v.get("prevout") or {}).get("value", 0),
                  reverse=True)[:3]
    now = time.time()
    for v in vins:
        val = (v.get("prevout") or {}).get("value", 0) / SAT
        if val < DORMANT_REC_BTC:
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
            return val, age_years
    return None


def names_str(by_ex, min_btc=0.0):
    return ", ".join(f"{k} {v:,.0f}" for k, v in by_ex.items() if v > min_btc)


def is_alarm(etype, amount_btc, dormant_val, ex_in):
    """The ONLY two conditions under which a Telegram push may occur:
    (a) a dormant UTXO >= WW_ALARM_DORMANT_EXCHANGE_BTC is spent and the
        tx's outputs flow into a labeled exchange (ex_in > 0);
    (b) a single exchange inflow >= WW_ALARM_INFLOW_BTC."""
    if dormant_val is not None and dormant_val >= ALARM_DORMANT_EXCHANGE_BTC and ex_in > 0:
        return True
    if etype == "exchange_in" and amount_btc >= ALARM_INFLOW_BTC:
        return True
    return False


async def analyze_tx(tx, labels, height, loop):
    """Classify one tx. Returns (event, push_message, alarm) or
    (None, None, False)."""
    txid = tx.get("txid", "")
    total_out = sum(v.get("value", 0) for v in tx.get("vout", [])) / SAT
    in_by_ex, out_by_ex = split_flows(tx, labels)
    ex_in = sum(in_by_ex.values())
    ex_out = sum(out_by_ex.values())
    link = f"https://mempool.space/tx/{txid}"
    shape = tx_shape(tx)
    n_in, n_out = len(tx.get("vin", [])), len(tx.get("vout", []))
    ts = (tx.get("status") or {}).get("block_time") or int(time.time())

    # same-exchange internal transfer: log-only, never recorded as in/out
    if in_by_ex and set(in_by_ex) == set(out_by_ex) and (ex_in >= EXCHANGE_REC_BTC or ex_out >= EXCHANGE_REC_BTC):
        log(f"internal exchange transfer (not recorded) {txid[:12]} "
            f"{list(in_by_ex)} in={ex_in:.0f} out={ex_out:.0f}")
        return None, None, False

    dormant = await check_dormant(tx, loop)
    price = None

    async def enrich(addr):
        """(cp_new, price) - one address lookup + cached price."""
        info = await loop.run_in_executor(None, fetch_address_info, addr)
        p = await loop.run_in_executor(None, fetch_btc_price_usd)
        cp_new = None
        if info is not None:
            cp_new = 1 if info["tx_count"] <= 1 else 0
        return cp_new, p

    def base_event(etype, amount, exchanges, cp_addr, cp_label, cp_new, interp):
        return {
            "ts": ts, "height": height, "txid": txid, "type": etype,
            "exchanges": exchanges, "amount_btc": amount,
            "usd_price": price, "amount_usd": (amount * price) if price else None,
            "counterparty": cp_addr or "", "cp_label": cp_label or "",
            "cp_new": cp_new, "shape": shape, "interpretation": interp,
            "link": link,
        }

    # --- exchange flow -------------------------------------------------
    if ex_in >= EXCHANGE_REC_BTC or ex_out >= EXCHANGE_REC_BTC:
        inflow = ex_in >= ex_out
        if inflow:
            top_ex = max(in_by_ex, key=in_by_ex.get)
            dest_addr, dest_val = None, 0
            for v in tx.get("vout", []):
                a = v.get("scriptpubkey_address")
                if a in labels and labels[a] == top_ex and v["value"] / SAT > dest_val:
                    dest_addr, dest_val = a, v["value"] / SAT
            cp_new, price = await enrich(dest_addr)
            interp = f"大额转入 {top_ex} 托管地址，可能为卖出或抵押前置，留意后续抛压"
            if dormant:
                interp = (f"沉睡 {dormant[1]:.1f} 年的 {dormant[0]:,.0f} BTC 筹码苏醒并流入交易所；"
                          + interp)
            ev = base_event("exchange_in", ex_in,
                            ", ".join(in_by_ex), dest_addr, top_ex, cp_new, interp)
            share = dest_val / total_out * 100 if total_out else 0
            new_tag = "，全新地址" if cp_new == 1 else ""
            msg = (f"🚨 鲸鱼监控 · 大额流入交易所（潜在抛压）\n"
                   f"{ex_in:,.0f} BTC{fmt_usd(ex_in, price)} → {names_str(in_by_ex, 1)}\n"
                   f"主地址 {short_addr(dest_addr)} 收 {dest_val:,.0f} BTC（占输出 {share:.0f}%{new_tag}）\n"
                   f"形状：{shape} | 输入 {n_in} · 输出 {n_out}\n"
                   f"解读：{interp}\n{link}")
            alarm = is_alarm("exchange_in", ex_in, dormant[0] if dormant else None, ex_in)
            return ev, msg, alarm
        top_ex = max(out_by_ex, key=out_by_ex.get)
        dest_addr, dest_val = top_output(tx)
        cp_new, price = await enrich(dest_addr)
        interp = f"{top_ex} 热钱包向外付款，属提现/冷钱包迁移类流出，卖压信号弱"
        if dormant:
            interp = (f"沉睡 {dormant[1]:.1f} 年的 {dormant[0]:,.0f} BTC 筹码苏醒并流出交易所；"
                      + interp)
        ev = base_event("exchange_out", ex_out,
                        ", ".join(out_by_ex), dest_addr,
                        labels.get(dest_addr, ""), cp_new, interp)
        share = dest_val / total_out * 100 if total_out else 0
        new_tag = "，全新地址" if cp_new == 1 else ""
        msg = (f"🐋 鲸鱼监控 · 大额流出交易所（提现）\n"
               f"{top_ex} → 外部钱包 {ex_out:,.0f} BTC{fmt_usd(ex_out, price)}\n"
               f"主接收 {short_addr(dest_addr)} {dest_val:,.0f} BTC（占输出 {share:.0f}%{new_tag}）\n"
               f"形状：{shape} | 输入 {n_in} · 输出 {n_out}\n"
               f"解读：{interp}\n{link}")
        alarm = is_alarm("exchange_out", ex_out, dormant[0] if dormant else None, ex_in)
        return ev, msg, alarm

    # --- dormant wake-up ------------------------------------------------
    if dormant:
        val, age_years = dormant
        dest_addr, dest_val = top_output(tx)
        cp_new, price = await enrich(dest_addr)
        if ex_in > 0:
            interp = (f"远古筹码苏醒且部分流向交易所（{names_str(in_by_ex)} BTC），"
                      f"警惕抛售或抵押出货")
            exchanges = ", ".join(in_by_ex)
        else:
            interp = "未流向任何已知交易所，更像换钱包/托管整理，而非直接抛售"
            exchanges = ""
        ev = base_event("dormant", val, exchanges, dest_addr,
                        labels.get(dest_addr, ""), cp_new, interp)
        share = dest_val / total_out * 100 if total_out else 0
        new_tag = "，全新地址" if cp_new == 1 else ""
        head = "🚨💤 鲸鱼监控 · 沉睡地址苏醒 → 流入交易所" if ex_in > 0 else "💤 鲸鱼监控 · 沉睡地址苏醒"
        msg = (f"{head}\n"
               f"一笔 {val:,.1f} BTC 的 UTXO 已沉睡 {age_years:.1f} 年，刚刚被花费"
               f"（整笔 {total_out:,.0f} BTC{fmt_usd(total_out, price)}）\n"
               f"去向 {short_addr(dest_addr)} {dest_val:,.0f} BTC（占输出 {share:.0f}%{new_tag}）\n"
               f"形状：{shape}\n"
               f"解读：{interp}\n{link}")
        alarm = is_alarm("dormant", val, val, ex_in)
        return ev, msg, alarm

    # --- unknown whale (record-only) ------------------------------------
    if total_out >= WHALE_REC_BTC and not in_by_ex and not out_by_ex:
        dest_addr, dest_val = top_output(tx)
        cp_new, price = await enrich(dest_addr)
        interp = "无任何已知交易所标签的大额转移，常见于机构内部调仓/场外结算，方向不明（仅记录）"
        ev = base_event("whale_unknown", total_out, "", dest_addr, "", cp_new, interp)
        return ev, None, False

    return None, None, False


async def process_block(height, labels, state, conn, loop):
    block_hash = await loop.run_in_executor(None, fetch_block_hash, height)

    def _scan():
        count = 0
        candidates = []
        for tx in fetch_block_txs(block_hash):
            count += 1
            total_out = sum(v.get("value", 0) for v in tx.get("vout", [])) / SAT
            total_in = sum((v.get("prevout") or {}).get("value", 0) for v in tx.get("vin", [])) / SAT
            if total_out >= MIN_TRIGGER_BTC or total_in >= DORMANT_REC_BTC:
                candidates.append(tx)
        return count, candidates
    n, candidates = await loop.run_in_executor(None, _scan)
    recorded = 0
    for tx in candidates:
        ev, msg, alarm = await analyze_tx(tx, labels, height, loop)
        if ev:
            if record_event(conn, ev):
                recorded += 1
                log(f"recorded {ev['type']} {ev['txid'][:12]} {ev['amount_btc']:.1f} BTC "
                    f"({ev['exchanges'] or 'no-label'})")
            if alarm and msg:
                log(f"SMOKE ALARM {ev['type']} {ev['txid'][:12]} - pushing")
                tg_send(msg)
    log(f"block {height} scanned: {n} txs, {len(candidates)} candidates, {recorded} recorded")


# --------------------------------------------------------------------------
# Main loop: poll chain tip, scan new blocks in order
# --------------------------------------------------------------------------

async def run(db_path):
    labels = load_labels()
    state = State()
    conn = open_db(db_path)
    loop = asyncio.get_running_loop()
    prune_old(conn)

    if state.last_height is None:
        state.last_height = await loop.run_in_executor(None, fetch_tip_height)
        state.save()
    log(f"watching for new blocks from height {state.last_height} "
        f"(record: exchange >= {EXCHANGE_REC_BTC} BTC, dormant >= {DORMANT_REC_BTC}/"
        f"{DORMANT_YEARS}y, whale >= {WHALE_REC_BTC}; smoke alarms only: "
        f"dormant->exchange >= {ALARM_DORMANT_EXCHANGE_BTC}, inflow >= {ALARM_INFLOW_BTC}; "
        f"db={db_path})")

    last_prune_day = datetime.now(timezone.utc).day
    while True:
        try:
            tip = await loop.run_in_executor(None, fetch_tip_height)
            while state.last_height < tip:
                nxt = state.last_height + 1
                await process_block(nxt, labels, state, conn, loop)
                state.last_height = nxt
                state.save()
            today = datetime.now(timezone.utc).day
            if today != last_prune_day:
                last_prune_day = today
                prune_old(conn)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log(f"poll/scan error: {e} - retrying in 30s")
            await asyncio.sleep(30)
        await asyncio.sleep(POLL_SECONDS)


# --------------------------------------------------------------------------
# Offline modes (verification): ingest single txs / scan a block range
# into a chosen DB. Push is always off in these modes.
# --------------------------------------------------------------------------

async def ingest_txs(txids, db_path):
    labels = load_labels()
    conn = open_db(db_path)
    loop = asyncio.get_running_loop()
    for txid in txids:
        try:
            tx = await loop.run_in_executor(None, fetch_tx, txid)
        except Exception as e:
            print(f"FETCH FAILED {txid}: {e}")
            continue
        height = (tx.get("status") or {}).get("block_height")
        ev, _msg, alarm = await analyze_tx(tx, labels, height, loop)
        if ev:
            record_event(conn, ev)
            print(f"RECORDED {ev['type']} {txid} {ev['amount_btc']:.1f} BTC "
                  f"exchanges={ev['exchanges']!r} cp={ev['counterparty']} "
                  f"cp_label={ev['cp_label']!r} cp_new={ev['cp_new']} "
                  f"shape={ev['shape']} interp={ev['interpretation']} "
                  f"ALARM={'yes' if alarm else 'no'}")
        else:
            print(f"NO EVENT {txid}")


async def scan_range(first, last, db_path):
    labels = load_labels()
    state = State()
    state.save = lambda: None
    conn = open_db(db_path)
    loop = asyncio.get_running_loop()
    for h in range(first, last + 1):
        try:
            await process_block(h, labels, state, conn, loop)
        except Exception as e:
            log(f"scan-range: block {h} failed: {e} - continuing")


def main():
    global NO_PUSH
    args = sys.argv[1:]
    db_path = DB_PATH
    if "--db" in args:
        i = args.index("--db")
        db_path = args[i + 1]
        del args[i:i + 2]
    if args and args[0] == "--ingest-tx":
        NO_PUSH = True  # offline verification never pushes
        asyncio.run(ingest_txs(args[1:], db_path))
        return
    if args and args[0] == "--scan-range":
        NO_PUSH = True  # offline verification never pushes
        asyncio.run(scan_range(int(args[1]), int(args[2]), db_path))
        return
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        log("NOTE: TG creds not set - smoke-alarm pushes will be log-only")
    try:
        asyncio.run(run(db_path))
    except KeyboardInterrupt:
        sys.exit(0)


if __name__ == "__main__":
    main()
