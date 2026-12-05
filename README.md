# whale-watch

Lightweight BTC large on-chain transfer monitor: **silent recording +
on-demand query**. Runs comfortably on a 1 GB RAM VPS (~30 MB RSS,
near-zero CPU). Pure Python standard library — no dependencies.

## Model

The daemon watches the chain tip and scans **every transaction in every
new block** via the [mempool.space](https://mempool.space) REST API (the
websocket `mempool-blocks` feed carries only block summaries — no
transactions — so block scanning is the reliable trigger). Significant
transfers are classified, enriched (USD value, top counterparty and
whether it is a brand-new address, transaction shape, a one-line
interpretation) and stored in a local SQLite database (`events.db`,
90-day retention, pruned daily). Nothing is pushed routinely — you pull
a report whenever you want it with `whale_query.py`.

### Recording rules

| Type | Threshold | Meaning |
| --- | --- | --- |
| `exchange_in` | ≥ 10 BTC | Tx sends to labeled exchange addresses (potential sell pressure) |
| `exchange_out` | ≥ 10 BTC | Tx spends from labeled exchange addresses (withdrawal) |
| `dormant` | ≥ 20 BTC, age ≥ 5 y | Spending a UTXO that slept for years; the record analyses where the coins went |
| `whale_unknown` | ≥ 500 BTC | Huge tx with no exchange label on either side (record-only) |

Same-exchange internal transfers are never recorded as in/out. Hourly /
daily exchange **net flow is derived by the query tool** from the stored
in/out records.

### Smoke alarm (the only pushes)

Exactly two extreme-event rules may send a Telegram message — everything
else is silent:

1. A dormant UTXO of **≥ 50 BTC** (age ≥ 5 y) is spent **and its outputs
   flow into a labeled exchange** (`WW_ALARM_DORMANT_EXCHANGE_BTC`).
2. A single **exchange inflow ≥ 1,000 BTC** (`WW_ALARM_INFLOW_BTC`).

## Query

```bash
.venv/bin/python whale_query.py                  # last 24 hours, all types
.venv/bin/python whale_query.py --days 7          # last 7 days
.venv/bin/python whale_query.py --hours 6 --type inflow
.venv/bin/python whale_query.py --type dormant    # inflow|outflow|dormant|whale|all
```

The report shows per-category counts and BTC/USD totals, net exchange
flow, and the top 5 events per category with time (Beijing), exchange,
amount, interpretation and a transaction link.

## Setup

```bash
python3 -m venv .venv
cp .env.example ~/.whale.env   # optional; thresholds + alarm tuning
```

Telegram credentials (`TG_BOT_TOKEN` / `TG_CHAT_ID`) are only needed for
the smoke alarm. If absent, `~/.btctrace.env` is read as a fallback
(`BTCTRACE_TG_TOKEN` / `BTCTRACE_TG_CHAT_ID`, handy when sharing a bot
with BTCTrace). Secrets never touch the repo: `.env` files are
git-ignored.

## Address labels

`labels.json` maps BTC addresses to exchange names:

```json
{ "exchanges": { "bc1q...": "Binance", "1A1z...": "Coinbase" } }
```

The shipped dataset contains **137,371 addresses across 34 exchanges**
(split across `labels.json` + `labels-2.json` shards — the loader merges
all `labels*.json` files transparently; the split exists only because the
expanded file exceeds the GitHub connector's single-push size limit),
built Dec 2026 from [WalletExplorer](https://www.walletexplorer.com)
wallet clusters filtered to significant addresses (balance ≥ 0.5 BTC or
≥ 50 incoming txs): Luno (38,629), Bittrex (18,657), Poloniex (16,247),
Kraken (12,963), Mercado Bitcoin (12,950), Huobi/HTX (9,259), OKCoin
(5,047), Bitstamp (4,546), CEX.IO (3,914) and 25 more, plus Binance's
official Nov 2022 transparency disclosure and proof-of-reserves
cold wallets for Binance / Bitfinex / Bybit. WalletExplorer does not
list Gemini, KuCoin, Gate.io, BitMEX, Deribit, Crypto.com, OKEx or
Coinbase, so those have no cluster entries; Binance / Bybit / OKX
publish proof-of-reserves only as interactive dashboards with no stable
machine-readable address list, so no hot wallets were guessed for them.
Labels are only as good as their source — extend or replace the file
with a dataset you trust; while empty, the exchange rules stay disabled
and the dormant / whale rules still work.

## Run

```bash
.venv/bin/python whale_watch.py
```

As a service (systemd unit included):

```bash
sudo cp whale-watch.service /etc/systemd/system/
sudo systemctl enable --now whale-watch
```

Offline tools (never send Telegram messages):

```bash
.venv/bin/python whale_watch.py --ingest-tx <txid> [--db /tmp/test.db]
.venv/bin/python whale_watch.py --scan-range <fromHeight> <toHeight> [--db /tmp/test.db]
```

## Notes & limitations

- Alerts fire at first confirmation (block scan), minutes after
  broadcast, in exchange for zero missed transactions.
- Total tx value includes change outputs, so amounts are approximate.
- A just-mined tip block can briefly 404 on the public mempool.space
  instance until it is indexed; the daemon retries and catches up.
- The public mempool.space instance is a free best-effort feed; point
  `MEMPOOL_API` at your own instance for production use.
