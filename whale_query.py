#!/usr/bin/env python3
"""
whale_query.py - on-demand report over whale-watch's events.db.

Usage:
  whale_query.py [--hours N | --days N] [--type inflow|outflow|dormant|whale|all]
                 [--db PATH]

Prints a formatted Chinese report for the window: per-category counts and
totals, net exchange flow, and the top 5 events per category with time,
exchange, amount, one-line interpretation and transaction link.

Pure standard library.
"""

import argparse
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

CST = timezone(timedelta(hours=8))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DB = os.path.join(BASE_DIR, "events.db")

TYPE_MAP = {
    "inflow": "exchange_in",
    "outflow": "exchange_out",
    "dormant": "dormant",
    "whale": "whale_unknown",
}
SECTIONS = [
    ("exchange_in", "交易所流入（潜在抛压）"),
    ("exchange_out", "交易所流出（提现）"),
    ("dormant", "沉睡地址苏醒"),
    ("whale_unknown", "无标签巨额转账（仅记录）"),
]


def fmt_time(ts):
    return datetime.fromtimestamp(ts, CST).strftime("%m-%d %H:%M")


def fmt_usd(usd):
    if usd is None:
        return ""
    if abs(usd) >= 1_000_000:
        return f"${usd / 1_000_000:.1f}M"
    return f"${usd:,.0f}"


def agg(conn, etype, since):
    row = conn.execute(
        "SELECT COUNT(*), COALESCE(SUM(amount_btc),0), COALESCE(SUM(amount_usd),0) "
        "FROM events WHERE type=? AND ts>=?", (etype, since)).fetchone()
    return row[0], row[1], row[2]


def top_events(conn, etype, since, limit=5):
    return conn.execute(
        "SELECT ts, exchanges, amount_btc, amount_usd, interpretation, link, "
        "counterparty, cp_label, cp_new, shape "
        "FROM events WHERE type=? AND ts>=? ORDER BY amount_btc DESC LIMIT ?",
        (etype, since, limit)).fetchall()


def main():
    ap = argparse.ArgumentParser(description="whale-watch on-demand report")
    ap.add_argument("--hours", type=float, default=None)
    ap.add_argument("--days", type=float, default=None)
    ap.add_argument("--type", choices=["inflow", "outflow", "dormant", "whale", "all"],
                    default="all")
    ap.add_argument("--db", default=DEFAULT_DB)
    a = ap.parse_args()

    if a.days is not None:
        span, span_label = a.days * 86400, f"{a.days:g} 天"
    elif a.hours is not None:
        span, span_label = a.hours * 3600, f"{a.hours:g} 小时"
    else:
        span, span_label = 24 * 3600, "24 小时"
    since = int(time.time() - span)

    if not os.path.exists(a.db):
        print(f"数据库不存在: {a.db}（监控服务可能尚未运行）")
        return 1
    conn = sqlite3.connect(f"file:{a.db}?mode=ro", uri=True)

    wanted = [t for t, _ in SECTIONS if a.type == "all" or TYPE_MAP[a.type] == t]
    titles = dict(SECTIONS)
    start_s = datetime.fromtimestamp(since, CST).strftime("%m-%d %H:%M")
    end_s = datetime.fromtimestamp(time.time(), CST).strftime("%m-%d %H:%M")

    out = [f"🐋 鲸鱼监控报告 · 过去 {span_label}（{start_s} ~ {end_s}，北京时间）", ""]

    stats = {}
    for etype in wanted:
        stats[etype] = agg(conn, etype, since)

    for etype in wanted:
        n, btc, usd = stats[etype]
        usd_s = f" · {fmt_usd(usd)}" if usd else ""
        out.append(f"{titles[etype]}：{n} 笔 · {btc:,.1f} BTC{usd_s}")
    if "exchange_in" in wanted and "exchange_out" in wanted:
        net_btc = stats["exchange_in"][1] - stats["exchange_out"][1]
        net_usd = stats["exchange_in"][2] - stats["exchange_out"][2]
        arrow = "净流入" if net_btc > 0 else "净流出"
        usd_s = f" · {fmt_usd(abs(net_usd))}" if net_usd else ""
        out.append(f"交易所净流量：{arrow} {abs(net_btc):,.1f} BTC{usd_s}")
    out.append("")

    if not any(stats[t][0] for t in wanted):
        out.append("（该时段无记录）")
        print("\n".join(out))
        return 0

    for etype in wanted:
        rows = top_events(conn, etype, since)
        if not rows:
            continue
        out.append(f"【{titles[etype]} · Top {len(rows)}】")
        for i, (ts, ex, btc, usd, interp, link, cp, cp_label, cp_new, shape) in enumerate(rows, 1):
            usd_s = f" ≈ {fmt_usd(usd)}" if usd else ""
            ex_s = f" · {ex}" if ex else ""
            out.append(f"{i}. {fmt_time(ts)}{ex_s} · {btc:,.1f} BTC{usd_s}")
            if interp:
                out.append(f"   解读：{interp}")
            out.append(f"   {link}")
        out.append("")

    print("\n".join(out).rstrip())
    return 0


if __name__ == "__main__":
    sys.exit(main())
