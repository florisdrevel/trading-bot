# Dragon Bot — Bitget USDT-futures bot

Runs on Railway (`python orderflow_scanner.py`), trades Bitget USDT-M perpetuals
through `trade_executor.py`, reports to Telegram (one chat per account).

## Strategies

| Strategy | Default | What it does |
|---|---|---|
| **TREND** | **live** | 4h breakout: close above the 40-bar high (below the 40-bar low) with the coin's 4h EMA50/EMA200 trend agreeing. Stop 3×ATR(4h); the stop then trails 8×ATR behind the best price. No fixed target, max hold 30 days. Runs on 44 coins (`TREND_COINS`), up to 12 positions at 0.5% risk each. |
| REVERSAL / CASCADE | paper | Order-flow exhaustion reversal (BTC 1h exhaustion + coin 5m RSI/volume/wick + order book + large trades). Signals are logged and scored, no orders. |
| QUANT | off | 1h multi-indicator confluence. |

### Why (backtests in `research/`)

Bitget data Dec 2023 – Dec 2026, the bot's 20 coins (`COINS` in orderflow_scanner.py), taker fees + slippage,
funding where Bitget provides it, stop assumed first when a bar hits both:

| | Trades | Avg / trade | Profit factor | Notes |
|---|---|---|---|---|
| TREND | 1,305 | **+0.15R** | 1.32 | positive in 2024, 2025, 2026; longs +0.20R, shorts +0.12R |
| REVERSAL (replicable gates) | 1,510 / yr | −0.13R | 0.75 | ≈0R before costs; costs ~0.15R on ~1% stops |
| QUANT | ~3,800 / yr | −0.02 to −0.09R | 0.84–0.95 | negative every year |
| Random entries, TREND exits | 1,200 | 0.00R | 1.00 | control: the engine has no built-in bias |

**Out-of-sample check:** the TREND parameters were chosen on those 20 coins.
On 24 other liquid perps that played no part in tuning, the same rules made
**+0.14R over 1,480 trades (PF 1.30)** — the same edge, so it isn't curve-fitted
to the original list. TREND now trades all 44 (`research/bt_universe.py`).

TREND portfolio Dec 2023 – Dec 2026, trail 5×ATR, realised P&L only (see the
five-year, marked-to-market table below for the current settings):

| | 8 × 0.75% (old) | 12 × 0.5% (default) | 12 × 0.75% | 16 × 0.75% |
|---|---|---|---|---|
| 20 coins | 27% / −28% | 25% / −25% | 34% / −35% | 40% / −40% |
| 44 coins | 22% / −27% | **29% / −24%** | 40% / −34% | 43% / −45% |

Return scales with total risk roughly one-for-one with drawdown; more, smaller
positions give a slightly better ratio. Worst month at the default ≈ −13%.
Past results; expect worse live.

### Five years, including the 2022 bear market (`research/bt_trend_5y.py`)

Dec 2021 – Dec 2026, hourly data back to late 2021 for ~20 of the coins. A
wider trail (8×ATR instead of 5) roughly doubles the average trade, +0.24R vs
+0.11R, and is better in both 2022–23 and 2024–26, on both coin groups and
both sides. Every nearby breakout length / initial stop is also positive.
Adding to winners (pyramiding) and a BTC 200-day filter didn't help.

Per trade by entry year (trail 8): 2022 −0.02R, 2023 +0.35R, 2024 +0.50R,
2025 −0.02R, 2026 +0.35R. About one trade in three wins, so long losing
streaks are normal; the top 5% of trades make all the profit.

Portfolio, 12 positions, **marked to market hourly**:

| Risk per trade | CAGR | Max drawdown | Worst month |
|---|---|---|---|
| 0.25% | ~25% | −26% | −9% |
| **0.5% (default)** | **~46%** | **−45%** | −17% |
| 0.75% | ~63% | −59% | −24% |
| BTC buy-and-hold | ~0% | −68% | −37% |

The worst drawdown at every risk level ran from Jun to Dec 2022 (post-Luna/FTX
chop) and took until Nov 2023 to recover. That is the realistic bad case to
size for.

Daily momentum portfolios (`research/bt_daily.py`) were also tested: the only
family that works is trend/momentum again (realistic Sharpe ~0.8, drawdowns
35–50%), 0.5–0.7 correlated with TREND. Short-term reversal loses every year.
The REVERSAL order-book and large-trade gates have no historical data, so they
can't be backtested — that's what paper mode measures. Promote it with
`REVERSAL_MODE=live` only if the daily summary shows a positive average R.

## Environment variables

| Variable | Default | |
|---|---|---|
| `BOT_MODE` | `LONG` | Which reversal side this process runs, and which positions it adopts after a restart |
| `TREND_ENABLED` | `true` | |
| `TREND_DIRECTIONS` | `BOT_MODE` | `LONG`, `SHORT` or `BOTH`. **With one Railway service, set `BOTH`** (shorts were 58% of TREND trades). With a LONG and a SHORT service on the same account, leave the default so they don't double-trade. |
| `TREND_RISK_PCT` | `0.005` | Risk per TREND trade, fraction of equity |
| `TREND_MAX_POSITIONS` | `12` | Whole account, checked when a TREND trade opens |
| `TREND_COINS` | 44 coins | Comma-separated, e.g. `BTCUSDT,ETHUSDT`; default is `COINS` + 24 (see orderflow_scanner.py) |
| `TREND_N` / `TREND_STOP_ATR` / `TREND_TRAIL_ATR` | `40` / `3.0` / `8.0` | |
| `TREND_LEVERAGE` | `5` | Margin only — risk is set by the stop distance |
| `TREND_MAX_NOTIONAL_PCT` | `0.6` | Cap per position, fraction of equity |
| `TREND_MAX_HOLD_H` | `720` | |
| `MAX_OPEN_POSITIONS` | `8` | Whole account, checked when a REVERSAL/CASCADE/QUANT trade opens |
| `REVERSAL_MODE` | `paper` | `off`, `paper` or `live` |
| `QUANT_ENABLED` | `false` | |
| `CASCADE_ENABLED` | `true` | Follows `REVERSAL_MODE` |
| `DATA_DIR` | `/app/data` if it exists, else `/tmp` | **Mount a Railway volume at `/app/data`** or trade history, ML progress and open-trade trail state are lost on each deploy |
| `BITGET_API_KEY[_N]`, `BITGET_SECRET_KEY[_N]`, `BITGET_PASSPHRASE[_N]`, `TELEGRAM_TOKEN[_N]`, `TELEGRAM_CHAT_ID[_N]`, `ACCOUNT_LABEL_N` | | One set per account |

## Telegram

- Trade opened / SL moved / trade closed per account.
- Daily summary (00:00 UTC): realised win rate, average R and net P&L per
  strategy (from Bitget position history, net of fees and funding), plus
  paper results for REVERSAL/CASCADE.

## Research and tests

```
pip install ccxt pandas numpy requests
python research/download.py      # ~20 min: 1y of 5m + 3y of 1h + funding, Bitget public API
python research/bt_trend.py      # parameter grid, in-sample vs last-year out-of-sample
python research/robust.py        # random-entry control, per-year/side, neighbours
python research/port.py          # portfolio: CAGR / drawdown by risk and position cap
python research/bt_universe.py   # TREND on 24 untuned coins + 44-coin portfolio grid
python research/download_early.py && python research/bt_trend_5y.py   # Dec 2021 on: trail, N×k, risk dial
python research/download_daily.py && python research/bt_daily.py   # daily portfolio strategies
python research/bt_reversal.py
python research/bt_quant.py
python tests/test_fixes.py && python tests/test_trend.py && python tests/test_recovered.py && python tests/test_caps.py && python tests/test_pnl.py
```

Tests use a fake Bitget client; they place no orders.

NEVER commit `.env`.
