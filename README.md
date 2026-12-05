# whale-watch

Lightweight BTC large on-chain transfer monitor with Telegram alerts.
Runs comfortably on a 1 GB RAM VPS (~50 MB RSS, near-zero CPU).

## What it watches

Data comes from the [mempool.space](https://mempool.space) public REST API.
The monitor watches the chain tip and scans **every transaction in every
new block** (the API's websocket `mempool-blocks` feed carries only block
summaries — no transactions — so block scanning is the reliable trigger).
Alerts fire at first confirmation, minutes after broadcast, in exchange
for zero missed transactions. Four rules, all threshold-tunable:

| Rule | Default | Meaning |
| --- | --- | --- |
| Exchange flow | ≥ 200 BTC | Single tx into / out of a labeled exchange address |
| Whale move | ≥ 1,000 BTC | Huge tx with no exchange label on either side |
| Hourly netflow | \|net\| ≥ 300 BTC | Exchange inflows − outflows over the last hour |
| Dormant wake-up | ≥ 50 BTC, ≥ 5 y | Spending a UTXO that slept for years |

## Setup

Pure Python standard library — no third-party packages required.

```bash
python3 -m venv .venv
cp .env.example ~/.whale.env   # fill in TG_BOT_TOKEN / TG_CHAT_ID
```

If `TG_BOT_TOKEN` / `TG_CHAT_ID` are absent, `~/.btctrace.env` is read as a
fallback (handy when sharing a bot with BTCTrace). Secrets never touch the
repo: `.env` files are git-ignored.

## Address labels

`labels.json` maps BTC addresses to exchange names:

```json
{ "exchanges": { "bc1q...": "Binance", "1A1z...": "Coinbase" } }
```

The shipped `labels.json` contains ~16,350 addresses built in Dec 2026:
WalletExplorer wallet clusters for Kraken (12,099), OKCoin (4,184) and
Bitfinex (57), filtered to significant addresses (balance ≥ 0.5 BTC or
≥ 50 incoming txs), plus Binance's official Nov 2022 transparency
disclosure and proof-of-reserves-attributed cold wallets for Binance,
Bitfinex and Bybit. Coinbase and OKX are not listed on WalletExplorer and
have no entries. Labels are only as good as their source — extend or
replace the file with a dataset you trust; while empty, the two
exchange-flow rules stay disabled and the whale-move / dormant rules
still work.

## Run

```bash
.venv/bin/python whale_watch.py
```

As a service (systemd unit included):

```bash
sudo cp whale-watch.service /etc/systemd/system/
sudo systemctl enable --now whale-watch
```

## Notes & limitations

- Raw large transfers are noisy: exchange internal wallet shuffles look like
  "inflows". The hourly-netflow rule exists to smooth that out — treat single
  tx alerts as "look", not "act".
- Total tx value includes change outputs, so amounts are approximate.
- The public mempool.space instance is a free best-effort feed; point
  `MEMPOOL_API` at your own instance for production use.
