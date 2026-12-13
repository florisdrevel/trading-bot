#!/usr/bin/env python3
"""
ORDERFLOW REVERSAL SCANNER — v3.0  (The Ultrabot)
═══════════════════════════════════════════════════
Strategy: Confirmed Exhaustion Reversal
  1. BTC 1h is extended & showing RSI exhaustion  → macro context
  2. Individual coin 15m RSI confirms local exhaustion → coin-level context
  3. Large informed money is starting to flow the OTHER way → orderflow confirmation
  4. Funding rate confirms crowded positioning → squeeze potential
  5. Volume spike on signal candle confirms institutional participation
  6. Price action shows rejection wick in reversal direction → PA confirmation
  7. ML scores the setup once trained on real data → learned pattern

Every gate serves a distinct purpose. No redundancy. No contradiction.

Removed from v2.2:
  - OI gate (Bitget doesn't return this via ccxt — was always 0)
  - BTC dominance gate (not meaningful for reversal setups)
  - VWAP gate (redundant with HTF extension — both measuring same thing)
  - Contradictory RSI thresholds (>55/>45 — too loose, now >65/<35)

Added in v3.0:
  - Per-coin 15m RSI confirmation gate (coin must also show exhaustion)
  - Volume spike gate (signal candle volume > 1.5x 20-period average)
  - Rejection wick gate (price action shows actual reversal attempt)
  - Liquidation cascade detector (secondary signal type — highest probability reversals)
  - Expanded ML features (13 features including all new gates)
  - Session awareness (Asia/London/NY — different volatility profiles)
  - Adaptive SL based on ATR not fixed % (respects actual coin volatility)
"""

import os, sys, time, json, sqlite3, threading, math
from datetime import datetime, timezone, timedelta
from dataclasses import dataclass
import numpy as np
import requests
import ccxt

# ══════════════════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════════════════
MODE    = os.getenv("BOT_MODE", "LONG")
VERBOSE = os.getenv("VERBOSE", "1") == "1"

# Bot identity used in all Telegram messages
BOT_ICON = "🤖🚀" if MODE == "LONG" else "🤖☄️"
BOT_NAME = f"{BOT_ICON} Long-Bot" if MODE == "LONG" else f"{BOT_ICON} Short-Bot"

COINS = [
    "BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT","XRPUSDT",
    "ADAUSDT","AVAXUSDT","LINKUSDT","DOGEUSDT","LTCUSDT",
    "ARBUSDT","OPUSDT","INJUSDT","SUIUSDT","NEARUSDT",
    "APTUSDT","FETUSDT","UNIUSDT","AAVEUSDT","TAOUSDT",
]

# ── Signal gates ──────────────────────────────────────────────────
OB_IMBALANCE_MIN   = 2.0    # OB ratio ≥2.0 LONG, ≤0.5 SHORT
LARGE_TRADE_USD    = 15_000 # minimum USD per qualifying trade
LARGE_TRADE_COUNT  = 2      # minimum qualifying trades in 5min window
FUNDING_MAX_LONG   = 0.0003 # block longs if funding too positive (crowded)
FUNDING_MIN_SHORT  = -0.0002# block shorts if funding too negative (crowded other way)
HTF_RSI_OB         = 65.0   # BTC 1h RSI must be above this for SHORT setups
HTF_RSI_OS         = 35.0   # BTC 1h RSI must be below this for LONG setups
HTF_EXTENSION_PCT  = 0.015  # BTC must be ≥1.5% from 1h EMA20
COIN_RSI_OB        = 60.0   # individual coin 15m RSI for SHORT (lower than BTC — lagging)
COIN_RSI_OS        = 40.0   # individual coin 15m RSI for LONG
VOL_SPIKE_MULT     = 1.5    # signal candle volume must be ≥1.5x the 20-bar average
WICK_MIN_RATIO     = 0.3    # rejection wick must be ≥30% of total candle range

# ── Risk management ───────────────────────────────────────────────
ATR_SL_MULT        = 1.5    # SL = 1.5x ATR from entry (adaptive, not fixed %)
ATR_TP_MULT        = 3.0    # TP = 3.0x ATR from entry (2:1 R/R minimum)

# Cascade fast-path settings
CASCADE_SL_BUFFER  = 0.5    # SL placed 0.5x ATR beyond cascade extreme
CASCADE_MIN_USD    = 75_000 # minimum cascade volume (same as detector)
CASCADE_COOLDOWN_S = 300    # 5min cooldown per symbol for cascade entries
SL_PCT_MAX         = 0.020  # cap SL at 2.0% — raised from 1.5% (ATR on volatile coins was capped too often)
SL_PCT_MIN         = 0.008  # floor SL at 0.8% — raised from 0.5% (0.5% stops triggered on noise)
TP_PCT             = 0.016  # used for outcome tracking only
MAX_HOLD_M         = 120    # 2h max hold — reversal either works fast or not
MAX_POS            = 3      # max 3 simultaneous positions (tighter than before)
COOLDOWN_S         = 3600   # 60min cooldown per coin
CASCADE_COOLDOWN_S = 1800   # 30min cooldown for cascade fast-path entries

# ── Cascade fast-path toggle ─────────────────────────────────────
# Set CASCADE_ENABLED=false in Railway env vars to disable entirely.
# Recommended: disable until ML hits 100 trades and retrains.
# The normal 8-gate reversal path fires quality signals independently.
# When disabled, cascade detection still runs in background (logged)
# but no trades are executed from it.
CASCADE_ENABLED    = os.getenv("CASCADE_ENABLED", "true").lower() == "true"

# ── Strategy switches (v4) ───────────────────────────────────────
# Backtests on Bitget data (Dec 2023 – Dec 2026, 20 coins, fees + slippage):
#   REVERSAL (replicable gates):  −0.13R/trade, ~zero edge before costs
#   QUANT thread:                 −0.02 to −0.09R/trade, every year
#   TREND 4h breakout + trail:    +0.15R/trade, positive every year, both sides
# Dec 2021 – Dec 2026, 44 coins, trail widened 5 → 8 ATR: +0.25R/trade;
#   ~flat in 2022 and 2025, strong in 2023/2024/2026 (research/bt_trend_5y.py)
# So TREND trades live by default, REVERSAL/CASCADE run as paper (logged and
# scored, no orders) until their live order-flow gates prove an edge in the
# daily per-strategy stats, and QUANT is off.
REVERSAL_MODE    = os.getenv("REVERSAL_MODE", "paper").lower()    # off | paper | live
QUANT_ENABLED    = os.getenv("QUANT_ENABLED", "false").lower() == "true"
TREND_ENABLED    = os.getenv("TREND_ENABLED", "true").lower() == "true"
TREND_DIRECTIONS = os.getenv("TREND_DIRECTIONS", MODE).upper()     # LONG | SHORT | BOTH
TREND_N          = int(os.getenv("TREND_N", "40"))          # Donchian lookback, 4h bars
TREND_STOP_ATR   = float(os.getenv("TREND_STOP_ATR", "3.0"))  # initial stop, × ATR(4h)
TREND_TRAIL_ATR  = float(os.getenv("TREND_TRAIL_ATR", "8.0")) # chandelier trail, × ATR(4h)
# TREND universe: the 20 reversal coins plus 24 liquid Bitget perps. The
# strategy was tuned on the first 20 only; on the other 24 (never used for
# tuning) it made +0.14R/trade over 1,480 trades — the same edge.
_TREND_DEFAULT_COINS = COINS + [
    "ALGOUSDT","ATOMUSDT","BCHUSDT","CFXUSDT","DOTUSDT","DYMUSDT","ENAUSDT","ETCUSDT",
    "FILUSDT","HBARUSDT","HYPEUSDT","JOEUSDT","ONDOUSDT","PEPEUSDT","RENDERUSDT","SEIUSDT",
    "STRKUSDT","TIAUSDT","TNSRUSDT","TRXUSDT","WIFUSDT","WLDUSDT","XLMUSDT","ZECUSDT",
]
TREND_COINS = [c.strip().upper() for c in os.getenv("TREND_COINS", "").split(",") if c.strip()] \
              or _TREND_DEFAULT_COINS

# ── ML ────────────────────────────────────────────────────────────
ML_RETRAIN_EVERY   = 14400  # retrain every 4h once we have enough data
ML_MIN_SAMPLES     = 100

# All features logged and used for ML — coherent set, no mismatches
ML_FEATURES = [
    "ob_ratio",         # orderbook imbalance
    "large_trade_count",# confirming large trades
    "large_trade_vol",  # total volume of confirming trades
    "funding",          # funding rate (crowding signal)
    "htf_rsi",          # BTC 1h RSI at signal time
    "htf_dist_ema",     # BTC % distance from 1h EMA20
    "coin_rsi_15m",     # coin's own 15m RSI
    "vol_spike_ratio",  # signal candle vol / 20-bar average
    "wick_ratio",       # rejection wick size ratio
    "atr_pct",          # ATR as % of price (volatility context)
    "hour_utc",         # hour of day (session context)
    "is_liq_cascade",   # 1 if liquidation cascade detected
    "btc_regime",       # 1=BULL, 0=BEAR (macro context)
    "sweep_found",      # 1 if swing level sweep detected (SMOG)
    "vol_regime",        # 0=LOW 1=NORMAL 2=HIGH 3=EXTREME
]

_DATA_DIR  = os.getenv("DATA_DIR", "/app/data" if os.path.isdir("/app/data") else "/tmp")
os.makedirs(_DATA_DIR, exist_ok=True)
os.makedirs(os.path.join(_DATA_DIR, "models"), exist_ok=True)
DB_PATH    = os.getenv("DB_PATH", os.path.join(_DATA_DIR, f"orderflow_{MODE.lower()}.db"))
MODELS_DIR = os.path.join(_DATA_DIR, "models")

# ══════════════════════════════════════════════════════════════════
#  EXCHANGE
# ══════════════════════════════════════════════════════════════════
_ex = ccxt.bitget({
    "enableRateLimit": True,
    "options": {"defaultType": "swap"},
    "timeout": 10000,
})

def _sym(symbol: str) -> str:
    return symbol.replace("USDT", "") + "/USDT:USDT"

# ══════════════════════════════════════════════════════════════════
#  CACHES
# ══════════════════════════════════════════════════════════════════
_btc_regime_cache = {"regime": "BULL", "val": 1, "ts": 0}
_htf_cache        = {"bias": "NEUTRAL", "extended": False, "rsi": 50.0,
                     "ema20": 0.0, "price": 0.0, "dist_pct": 0.0, "ts": 0}
_news_cache       = {"events": [], "ts": 0}
_liq_cache        = {}   # symbol -> {"cascade": bool, "ts": float}
_vol_cache        = {"rv": 0.02, "regime": "NORMAL", "multipliers": {}, "ts": 0}
_liq_alerted      = {}   # symbol -> last alert timestamp (spam prevention)

# News fallback calendar
_NEWS_FALLBACK = [
    (4,  2, 12, 30, "US Jobs Report",       15, 10),
    (4,  9, 18,  0, "FOMC Minutes",          15, 30),
    (4, 10, 12, 30, "US CPI",                15, 10),
    (4, 16, 12, 30, "US Retail Sales",       15, 10),
    (4, 30, 12, 30, "US GDP",                15, 10),
    (5,  2, 12, 30, "US Jobs Report",        15, 10),
    (5,  7, 18,  0, "FOMC Decision",         15, 30),
    (5,  7, 18, 30, "FOMC Press Conference", 15, 30),
    (5, 13, 12, 30, "US CPI",                15, 10),
    (5, 15, 12, 30, "US Retail Sales",       15, 10),
    (5, 29, 12, 30, "US GDP",                15, 10),
]
_FOMC_KEYWORDS = ["fomc", "federal reserve", "fed decision", "powell",
                  "interest rate", "monetary policy"]

# ML globals
_long_model  = None
_short_model = None
_long_meta   = {}
_short_meta  = {}

# ══════════════════════════════════════════════════════════════════
#  TELEGRAM
# ══════════════════════════════════════════════════════════════════
# Loaded once — the same account list Scanner uses to build its executors.
# Each Bitget account is paired with its own Telegram chat (see
# trade_executor.load_account_configs), so strategy-level messages that
# aren't tied to one account's wallet (signal fired, ML update, daily
# summary skeleton) go out to every configured chat here.
try:
    from trade_executor import load_account_configs as _load_account_configs
    _ACCOUNTS = _load_account_configs()
except Exception:
    _ACCOUNTS = []

def tg(msg: str):
    if not _ACCOUNTS:
        print(f"[TG] {msg[:120]}")
        return
    seen_chats = set()
    for acc in _ACCOUNTS:
        token, chat_id = acc.telegram_token, acc.telegram_chat_id
        if not token or not chat_id or (token, chat_id) in seen_chats:
            continue
        seen_chats.add((token, chat_id))
        try:
            requests.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": chat_id, "text": msg, "parse_mode": "HTML"},
                timeout=10
            )
        except Exception as e:
            print(f"[TG err] {e}")

# ══════════════════════════════════════════════════════════════════
#  SIGNAL DATACLASS
# ══════════════════════════════════════════════════════════════════
try:
    from trade_executor import Signal
except Exception:
    from dataclasses import dataclass as _dc
    @_dc
    class Signal:
        symbol: str; direction: str; entry: float
        sl: float; tp1: float; tp2: float; tp3: float
        atr: float = 0.0; score: float = 7.0; rr: float = 2.0
        regime: str = "REVERSAL"; reasons: list = None
        def __post_init__(self):
            if self.reasons is None: self.reasons = []

# ══════════════════════════════════════════════════════════════════
#  DATABASE
# ══════════════════════════════════════════════════════════════════
def init_db():
    conn = sqlite3.connect(DB_PATH)
    # Create table with full v3.0 schema
    conn.execute(f"""CREATE TABLE IF NOT EXISTS signals (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts TEXT, symbol TEXT, direction TEXT,
        entry REAL, sl REAL, tp REAL, atr REAL,
        {', '.join(f"{f} REAL" for f in ML_FEATURES)},
        ml_prob REAL, score REAL,
        outcome TEXT, pnl_pct REAL, hold_min REAL,
        source TEXT, executed REAL, exit_price REAL, r_mult REAL, net_pnl_usd REAL
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS ml_params (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts TEXT, auc REAL, win_rate REAL, n_trades INTEGER, features TEXT
    )""")
    # ── Migration: add any missing columns to existing table ──────
    # Needed when upgrading from v2.x DB which lacks v3.0 columns.
    existing = {row[1] for row in conn.execute("PRAGMA table_info(signals)")}
    new_cols  = ["atr"] + ML_FEATURES + ["score"]
    for col in new_cols:
        if col not in existing:
            try:
                conn.execute(f"ALTER TABLE signals ADD COLUMN {col} REAL DEFAULT 0")
                print(f"  [DB] Migrated: added column '{col}' to signals table")
            except Exception as _e:
                pass  # column may already exist in some edge cases
    # v3.1 columns: strategy source, whether it was actually executed, and the
    # realised result (net of fees) reported by the executor on close.
    for col, typ in [("source", "TEXT"), ("executed", "REAL"), ("exit_price", "REAL"),
                     ("r_mult", "REAL"), ("net_pnl_usd", "REAL")]:
        if col not in existing:
            try:
                conn.execute(f"ALTER TABLE signals ADD COLUMN {col} {typ}")
                print(f"  [DB] Migrated: added column '{col}' to signals table")
            except Exception:
                pass
    conn.commit(); conn.close()

# Rows the ML trains on / counts toward ML_MIN_SAMPLES. Rows written before
# v3.1 have source NULL: they include signals that were never executed and
# were labelled from the ticker 10 minutes later, so they are excluded.
_ML_ROWS_SQL = ("outcome IN ('WIN','LOSS') AND source IN ('REVERSAL','CASCADE')")

def log_signal(data: dict) -> int:
    """Insert a signal row; returns its id (0 on failure)."""
    try:
        conn = sqlite3.connect(DB_PATH)
        cols = ",".join(data.keys())
        vals = ",".join(["?"] * len(data))
        cur  = conn.execute(f"INSERT INTO signals ({cols}) VALUES ({vals})", list(data.values()))
        conn.commit(); row_id = cur.lastrowid; conn.close()
        return row_id or 0
    except Exception as e:
        print(f"  [DB] log error: {e}")
        return 0

def update_outcome(sig_id: int, outcome: str, pnl: float, hold: float,
                   exit_price: float = None, r_mult: float = None,
                   net_pnl_usd: float = None) -> bool:
    """Label a signal once. Returns False if it was already labelled (e.g. the
    same signal executed on several accounts — the first close wins)."""
    try:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.execute(
            "UPDATE signals SET outcome=?,pnl_pct=?,hold_min=?,exit_price=?,"
            "r_mult=?,net_pnl_usd=? WHERE id=? AND outcome IS NULL",
            (outcome, pnl, hold, exit_price, r_mult, net_pnl_usd, sig_id))
        conn.commit(); changed = cur.rowcount > 0; conn.close()
        return changed
    except Exception as e:
        print(f"  [DB] update error: {e}")
        return False

def count_completed():
    try:
        conn = sqlite3.connect(DB_PATH)
        n = conn.execute(
            f"SELECT COUNT(*) FROM signals WHERE {_ML_ROWS_SQL}").fetchone()[0]
        conn.close(); return n
    except: return 0

# ══════════════════════════════════════════════════════════════════
#  MARKET DATA
# ══════════════════════════════════════════════════════════════════
def get_ob(symbol: str) -> float:
    """Order book bid/ask volume ratio. >1 = bid pressure, <1 = ask pressure."""
    try:
        ob   = _ex.fetch_order_book(_sym(symbol), limit=20)
        bids = ob.get("bids", []); asks = ob.get("asks", [])
        if not bids or not asks: return 1.0
        bv = sum(float(b[0]) * float(b[1]) for b in bids)
        av = sum(float(a[0]) * float(a[1]) for a in asks)
        return round(bv / av, 3) if av > 0 else 1.0
    except Exception as e:
        if VERBOSE: print(f"  [OB err] {symbol}: {e}")
        return 1.0

def get_large_trades(symbol: str) -> dict:
    """Count and volume of large trades in the last 5 minutes."""
    try:
        trades = _ex.fetch_trades(_sym(symbol), limit=300)
        cutoff = time.time() - 300
        bc = sc = 0; bv = sv = 0.0
        for t in trades:
            if t["timestamp"] and t["timestamp"] / 1000 < cutoff: continue
            usd = float(t["price"]) * float(t["amount"])
            if usd < LARGE_TRADE_USD: continue
            if t["side"] == "buy": bc += 1; bv += usd
            else:                  sc += 1; sv += usd
        return {"buy_count": bc, "sell_count": sc, "buy_vol": bv, "sell_vol": sv}
    except:
        return {"buy_count": 0, "sell_count": 0, "buy_vol": 0.0, "sell_vol": 0.0}

def get_funding(symbol: str) -> float:
    try:
        fr = _ex.fetch_funding_rate(_sym(symbol))
        return float(fr.get("fundingRate", 0) or 0)
    except: return 0.0

def get_ohlcv_analysis(symbol: str, timeframe: str = "15m", limit: int = 60) -> dict:
    """
    Fetch OHLCV and compute:
    - RSI14
    - ATR14
    - Volume spike ratio (last candle vs 20-bar average)
    - Rejection wick ratio (wick size vs total range)
    Returns dict with all computed values.
    """
    try:
        ohlcv = _ex.fetch_ohlcv(_sym(symbol), timeframe, limit=limit)
        if len(ohlcv) < 22:
            return {}

        # The exchange returns the still-forming candle last. Indicators are
        # computed on CLOSED candles only, so a signal can't appear and then
        # vanish within the same bar. The live price (forming close) is kept
        # separately for entry/SL/TP placement, and the full arrays (including
        # the forming candle) are returned for the swing/sweep/cascade logic,
        # which already indexes [-2] as "last closed".
        live_price = ohlcv[-1][4]
        closed     = ohlcv[:-1]

        opens  = [k[1] for k in closed]
        highs  = [k[2] for k in closed]
        lows   = [k[3] for k in closed]
        closes = [k[4] for k in closed]
        vols   = [k[5] for k in closed]

        # RSI14
        gains, losses = [], []
        for i in range(-14, 0):
            diff = closes[i] - closes[i - 1]
            gains.append(max(diff, 0))
            losses.append(max(-diff, 0))
        avg_g = sum(gains) / 14
        avg_l = sum(losses) / 14
        rsi = 100 - (100 / (1 + avg_g / avg_l)) if avg_l > 0 else 50.0

        # ATR14 (true range)
        trs = []
        for i in range(-14, 0):
            tr = max(
                highs[i] - lows[i],
                abs(highs[i] - closes[i - 1]),
                abs(lows[i] - closes[i - 1])
            )
            trs.append(tr)
        atr = sum(trs) / 14
        atr_pct = atr / live_price if live_price > 0 else 0.01

        # Volume spike: last candle vs 20-bar average
        avg_vol = sum(vols[-21:-1]) / 20 if len(vols) >= 21 else sum(vols) / len(vols)
        vol_spike = vols[-1] / avg_vol if avg_vol > 0 else 1.0

        # Rejection wick
        last_open  = opens[-1]
        last_close = closes[-1]
        last_high  = highs[-1]
        last_low   = lows[-1]
        total_range = last_high - last_low
        if total_range > 0:
            # For SHORT: upper wick (rejection of highs)
            upper_wick = last_high - max(last_open, last_close)
            # For LONG: lower wick (rejection of lows)
            lower_wick = min(last_open, last_close) - last_low
            upper_wick_ratio = upper_wick / total_range
            lower_wick_ratio = lower_wick / total_range
        else:
            upper_wick_ratio = lower_wick_ratio = 0.0

        return {
            "rsi":              round(rsi, 1),
            "atr":              round(atr, 6),
            "atr_pct":          round(atr_pct, 5),
            "vol_spike":        round(vol_spike, 2),
            "upper_wick_ratio": round(upper_wick_ratio, 3),
            "lower_wick_ratio": round(lower_wick_ratio, 3),
            "close":            live_price,
            # Raw arrays (forming candle included) for swing/sweep detection
            "highs":  [k[2] for k in ohlcv],
            "lows":   [k[3] for k in ohlcv],
            "closes": [k[4] for k in ohlcv],
        }
    except Exception as e:
        if VERBOSE: print(f"  [OHLCV err] {symbol} {timeframe}: {e}")
        return {}

# ══════════════════════════════════════════════════════════════════
#  MULTI-TIMEFRAME ANALYSIS (5m timing + 1m momentum)
# ══════════════════════════════════════════════════════════════════
def get_mtf_analysis(symbol: str, direction: str) -> dict:
    """
    Two additional timeframe layers for precision entry timing.

    5m layer — confirmation timing:
      RSI on 5m is more responsive than 15m — gives earlier exhaustion signal.
      Volume spike and rejection wick on 5m reduces lag from 15m.
      15m stays for ATR and swing levels (structural context needs longer bars).

    1m layer — momentum confirmation:
      Last 3 closed 1m candles must show directional momentum starting.
      For SHORT: ≥2 of 3 candles are bearish (close < open)
      For LONG:  ≥2 of 3 candles are bullish (close > open)
      This confirms the reversal has actually started, not just that
      conditions are ripe. Prevents entering a still-falling knife.

    Returns dict with all computed values. Falls back gracefully on API errors.
    """
    result = {
        "rsi_5m":          50.0,   # 5m RSI
        "vol_spike_5m":    1.0,    # 5m volume spike vs 20-bar avg
        "upper_wick_5m":   0.0,    # 5m upper wick ratio
        "lower_wick_5m":   0.0,    # 5m lower wick ratio
        "momentum_1m":     False,  # 1m momentum confirms direction
        "momentum_score":  0,      # how many of 3 candles confirm (0-3)
        "ok":              False,  # True if both fetches succeeded
    }

    # ── 5m analysis ──────────────────────────────────────────────
    try:
        ohlcv_5m = _ex.fetch_ohlcv(_sym(symbol), "5m", limit=40)
        if len(ohlcv_5m) >= 20:
            opens  = [k[1] for k in ohlcv_5m]
            highs  = [k[2] for k in ohlcv_5m]
            lows   = [k[3] for k in ohlcv_5m]
            closes = [k[4] for k in ohlcv_5m]
            vols   = [k[5] for k in ohlcv_5m]

            # RSI14 on 5m — closed candles only ([-1] is still forming)
            gains = [max(closes[i]-closes[i-1], 0) for i in range(-15, -1)]
            losses= [max(closes[i-1]-closes[i], 0) for i in range(-15, -1)]
            avg_g = sum(gains)/14; avg_l = sum(losses)/14
            result["rsi_5m"] = round(
                100 - (100/(1 + avg_g/avg_l)) if avg_l > 0 else 50.0, 1)

            # Volume spike on 5m (last closed candle vs 20-bar avg)
            avg_vol = sum(vols[-22:-2])/20
            result["vol_spike_5m"] = round(vols[-2]/avg_vol if avg_vol > 0 else 1.0, 2)

            # Wick ratios on 5m (use [-2] = last closed candle)
            total_range = highs[-2] - lows[-2]
            if total_range > 0:
                uw = (highs[-2] - max(opens[-2], closes[-2])) / total_range
                lw = (min(opens[-2], closes[-2]) - lows[-2]) / total_range
                result["upper_wick_5m"] = round(uw, 3)
                result["lower_wick_5m"] = round(lw, 3)
    except Exception as e:
        if VERBOSE: print(f"  [MTF 5m err] {symbol}: {e}")

    # ── 1m momentum check ────────────────────────────────────────
    try:
        ohlcv_1m = _ex.fetch_ohlcv(_sym(symbol), "1m", limit=6)
        if len(ohlcv_1m) >= 4:
            # Use last 3 closed candles ([-4:-1], excluding still-forming [-1])
            candles = ohlcv_1m[-4:-1]
            if direction == "SHORT":
                # Bearish: close < open
                bearish = sum(1 for c in candles if c[4] < c[1])
                result["momentum_score"] = bearish
                result["momentum_1m"]    = bearish >= 2
            else:
                # Bullish: close > open
                bullish = sum(1 for c in candles if c[4] > c[1])
                result["momentum_score"] = bullish
                result["momentum_1m"]    = bullish >= 2
            result["ok"] = True
    except Exception as e:
        if VERBOSE: print(f"  [MTF 1m err] {symbol}: {e}")
        result["ok"] = True  # don't fail on 1m error — treat as soft confirmation

    return result


# ══════════════════════════════════════════════════════════════════
#  SWING DETECTION (SMOG-inspired)
# ══════════════════════════════════════════════════════════════════
def find_swing_levels(highs: list, lows: list, closes: list,
                      lookback: int = 24) -> dict:
    """
    Find the most recent significant swing high and swing low
    within the last `lookback` candles of the 15m chart.

    A swing high: candle whose high is higher than the N candles
    before AND after it (pivot point). N=3 balances sensitivity vs noise.
    A swing low: same logic inverted.

    Returns the most recent swing high and swing low prices,
    plus how many candles ago they occurred.
    """
    N = 3  # pivot strength — candles on each side
    n = len(highs)
    if n < lookback + N * 2:
        return {"swing_high": None, "swing_low": None,
                "high_bars_ago": None, "low_bars_ago": None}

    # Search within lookback window, from most recent backward
    swing_high = None; high_bars_ago = None
    swing_low  = None; low_bars_ago  = None

    # Exclude the very last candle (still forming) — use [-2] as most recent closed
    search_range = range(n - 2, max(n - lookback - 2, N), -1)

    for i in search_range:
        if i < N or i >= n - N:
            continue

        # Pivot high: higher than N candles on each side
        if (swing_high is None and
                highs[i] == max(highs[i-N:i+N+1])):
            swing_high    = highs[i]
            high_bars_ago = (n - 1) - i  # how many bars ago

        # Pivot low: lower than N candles on each side
        if (swing_low is None and
                lows[i] == min(lows[i-N:i+N+1])):
            swing_low    = lows[i]
            low_bars_ago = (n - 1) - i

        if swing_high is not None and swing_low is not None:
            break

    return {
        "swing_high":    swing_high,
        "swing_low":     swing_low,
        "high_bars_ago": high_bars_ago,
        "low_bars_ago":  low_bars_ago,
    }


def check_sweep(direction: str, coin_data: dict) -> tuple:
    """
    Detect a liquidity sweep of the most recent swing level.

    SMOG Sweep definition:
      SHORT setup: current candle's HIGH broke above the recent swing high
                   but CLOSED back below it (wick above, close below)
      LONG setup:  current candle's LOW broke below the recent swing low
                   but CLOSED back above it (wick below, close above)

    This is the "liquidity grab" — stops above/below structure got hunted,
    trapping breakout traders, before the real move reverses.

    Returns (swept: bool, sweep_level: float, reason: str)
    """
    highs  = coin_data.get("highs", [])
    lows   = coin_data.get("lows",  [])
    closes = coin_data.get("closes",[])

    if len(highs) < 10:
        return False, 0.0, "insufficient data"

    swings = find_swing_levels(highs, lows, closes)

    if direction == "SHORT":
        swing_level = swings["swing_high"]
        bars_ago    = swings["high_bars_ago"]
        if swing_level is None:
            return False, 0.0, "no swing high found"

        # Current candle: last closed candle is [-2] ([-1] still forming)
        current_high  = highs[-2]
        current_close = closes[-2]

        swept = current_high > swing_level and current_close < swing_level
        if swept:
            reason = (f"swept swing high ${swing_level:.4g} "
                      f"({bars_ago}bars ago) — wick above, closed below")
        else:
            reason = (f"no sweep: high ${current_high:.4g} vs "
                      f"swing ${swing_level:.4g} | close ${current_close:.4g}")
        return swept, swing_level, reason

    else:  # LONG
        swing_level = swings["swing_low"]
        bars_ago    = swings["low_bars_ago"]
        if swing_level is None:
            return False, 0.0, "no swing low found"

        current_low   = lows[-2]
        current_close = closes[-2]

        swept = current_low < swing_level and current_close > swing_level
        if swept:
            reason = (f"swept swing low ${swing_level:.4g} "
                      f"({bars_ago}bars ago) — wick below, closed above")
        else:
            reason = (f"no sweep: low ${current_low:.4g} vs "
                      f"swing ${swing_level:.4g} | close ${current_close:.4g}")
        return swept, swing_level, reason


def get_structure_tp(direction: str, coin_data: dict,
                     entry: float, atr: float,
                     actual_sl: float = None) -> float:
    """
    Find the next opposing swing level as take-profit target.

    SMOG targets the "liquidity on the opposite side" — the previous
    swing high for longs (where short stops cluster), the previous
    swing low for shorts (where long stops cluster).

    Rules:
    - TP must give at least 2:1 R/R vs the ACTUAL SL distance
      (uses actual_sl if provided, otherwise estimates from ATR)
    - TP must be within 8x ATR (realistic target, not pie in the sky)
    - Falls back to ATR-based TP if no valid swing exists

    Returns the TP price.
    """
    swings = find_swing_levels(
        coin_data.get("highs",  []),
        coin_data.get("lows",   []),
        coin_data.get("closes", []),
    )
    # Use actual SL distance if provided — prevents R/R mismatch when
    # ATR-based estimate differs from clamped actual SL
    if actual_sl is not None and actual_sl > 0:
        sl_dist = abs(entry - actual_sl)
    else:
        sl_dist = atr * ATR_SL_MULT
    min_tp_dist = sl_dist * 2.0    # minimum 2:1 R/R vs actual SL
    max_tp_dist = atr * 8.0        # maximum realistic target

    if direction == "LONG":
        target = swings["swing_high"]
        if target and target > entry:
            dist = target - entry
            if min_tp_dist <= dist <= max_tp_dist:
                return target
    else:  # SHORT
        target = swings["swing_low"]
        if target and target < entry:
            dist = entry - target
            if min_tp_dist <= dist <= max_tp_dist:
                return target

    # Fallback to ATR-based TP
    tp_pct = max(SL_PCT_MIN * 2.0, (atr * ATR_TP_MULT) / entry)
    return entry * (1 + tp_pct) if direction == "LONG" else entry * (1 - tp_pct)


def get_liquidation_cascade(symbol: str) -> bool:
    """
    Returns cached liquidation cascade result for symbol.
    Detection uses the public trade fills feed — large liquidations appear
    as clusters of large same-side trades in a short window.
    Background thread updates cache every 30s independently of signal pipeline.
    """
    cached = _liq_cache.get(symbol, {})
    return cached.get("cascade", False)


def _detect_cascade_from_trades(symbol: str) -> dict:
    """
    Liquidation cascade detection using public trade fills.

    Bitget has no public liquidation-specific endpoint — but liquidations
    are forced market orders and appear in the public fills feed.
    A cascade signature: many large same-side trades clustering in a short
    window, with accelerating pace (trades arriving faster than normal).

    Cascade definition:
      ≥5 trades of ≥$10k on the same side within 2 minutes
      AND total USD on that side ≥ $75k
      AND trade pace in last 30s is 2x the pace in the prior 90s

    Returns dict with counts, volumes, and cascade bool per side.
    """
    try:
        trades = _ex.fetch_trades(_sym(symbol), limit=300)
        now    = time.time()

        # Bucket into: last 30s, last 2min, last 5min
        t30s  = [t for t in trades
                 if t["timestamp"] and now - t["timestamp"]/1000 <= 30]
        t2min = [t for t in trades
                 if t["timestamp"] and now - t["timestamp"]/1000 <= 120]

        def count_side(trade_list, side, min_usd=10_000):
            n, vol = 0, 0.0
            for t in trade_list:
                if t["side"] != side: continue
                usd = float(t["price"]) * float(t["amount"])
                if usd >= min_usd:
                    n += 1; vol += usd
            return n, vol

        # 2-minute window counts
        bn2, bv2 = count_side(t2min, "buy")
        sn2, sv2 = count_side(t2min, "sell")

        # 30-second window counts (pace check)
        bn30, bv30 = count_side(t30s, "buy",  min_usd=5_000)
        sn30, sv30 = count_side(t30s, "sell", min_usd=5_000)

        # Pace ratio: are trades accelerating?
        # If 30s count is > 40% of 2min count, pace is accelerating
        buy_accel  = (bn30 / max(bn2, 1)) >= 0.4 if bn2 >= 3 else False
        sell_accel = (sn30 / max(sn2, 1)) >= 0.4 if sn2 >= 3 else False

        # Cascade: ≥5 large trades, ≥$75k, accelerating
        casc_usd_min = get_scaled_thresholds()["cascade_usd"]
        buy_cascade  = bn2 >= 5 and bv2 >= casc_usd_min and buy_accel
        sell_cascade = sn2 >= 5 and sv2 >= casc_usd_min and sell_accel

        return {
            "buy_count_2m":  bn2, "buy_vol_2m":  bv2,
            "sell_count_2m": sn2, "sell_vol_2m": sv2,
            "buy_accel":  buy_accel,  "buy_cascade":  buy_cascade,
            "sell_accel": sell_accel, "sell_cascade": sell_cascade,
        }
    except Exception as e:
        if VERBOSE: print(f"  [LIQ detect err] {symbol}: {e}")
        return {}


def _scan_liquidations_loop():
    """
    Background thread — scans all coins for liquidation cascades every 30s.
    Uses trade fills clustering to detect forced liquidation events.

    For LONG bot:  sell cascades = shorts being liquidated = potential bottom
    For SHORT bot: buy cascades  = longs being liquidated = potential top

    Results cached in _liq_cache so check() reads them instantly.
    [LIQ] log lines confirm the detector is alive and working.
    """
    print("  [LIQ] Background liquidation scanner started (trade-cluster method)")
    while True:
        try:
            for sym in COINS:
                result = _detect_cascade_from_trades(sym)
                if not result:
                    _liq_cache[sym] = {"cascade": False, "ts": time.time()}
                    time.sleep(0.3)
                    continue

                # Which cascade matters depends on bot direction
                if MODE == "LONG":
                    # Sell cascade = shorts getting rinsed = buy the reversal
                    cascade   = result["sell_cascade"]
                    count     = result["sell_count_2m"]
                    signal_usd= result["sell_vol_2m"]
                    side_label= "SELL cascade (short liqs)"
                else:
                    # Buy cascade = longs getting rinsed = short the reversal
                    cascade   = result["buy_cascade"]
                    count     = result["buy_count_2m"]
                    signal_usd= result["buy_vol_2m"]
                    side_label= "BUY cascade (long liqs)"

                _liq_cache[sym] = {"cascade": cascade, "ts": time.time(), **result}

                # Alert cooldown: 5 minutes per symbol to prevent spam
                # A cascade persists in the 2-min window for multiple loops —
                # without cooldown the same event triggers repeated alerts
                last_alert  = _liq_alerted.get(sym, 0)
                alert_ready = time.time() - last_alert > 300  # 5 min cooldown

                if cascade and alert_ready:
                    _liq_alerted[sym] = time.time()
                    # Log to Railway only — no Telegram until trade executes
                    print(f"  [LIQ] 🚨 {sym}: {side_label} | "
                          f"{count} trades | ${signal_usd:,.0f} in 2min")
                elif cascade and not alert_ready:
                    remaining = int(300 - (time.time() - last_alert))
                    if VERBOSE:
                        print(f"  [LIQ] {sym}: cascade ongoing "
                              f"(alert cooldown {remaining}s)")
                elif VERBOSE:
                    # Always log so we know detector is alive
                    bc = result["buy_count_2m"]; bv = result["buy_vol_2m"]
                    sc = result["sell_count_2m"]; sv = result["sell_vol_2m"]
                    if bc > 0 or sc > 0:
                        print(f"  [LIQ] {sym}: "
                              f"buy={bc}(${bv:,.0f}) sell={sc}(${sv:,.0f})"
                              + (" 🔥accel" if result.get("buy_accel") or result.get("sell_accel") else ""))

                time.sleep(0.4)

        except Exception as e:
            print(f"  [LIQ loop err] {e}")
        time.sleep(30)


# ══════════════════════════════════════════════════════════════════
#  BTC MACRO REGIME (Daily MA200)
# ══════════════════════════════════════════════════════════════════
def get_btc_regime() -> dict:
    """
    BTC daily MA200 regime. Refreshed every 4 hours.
    BULL = price above MA200 (reversal shorts are counter-trend — tighter)
    BEAR = price below MA200 (reversal longs are counter-trend — tighter)
    Returns {"regime": "BULL"|"BEAR", "val": 1|0}
    """
    global _btc_regime_cache
    if time.time() - _btc_regime_cache["ts"] < 14400:
        return _btc_regime_cache
    try:
        ohlcv  = _ex.fetch_ohlcv("BTC/USDT:USDT", "1d", limit=201)
        closes = [k[4] for k in ohlcv]
        ma200  = sum(closes[-200:]) / 200
        regime = "BULL" if closes[-1] > ma200 else "BEAR"
        _btc_regime_cache = {"regime": regime, "val": 1 if regime == "BULL" else 0,
                             "ts": time.time()}
        print(f"  [Regime] BTC ${closes[-1]:,.0f} vs MA200 ${ma200:,.0f} → {regime}")
    except Exception as e:
        print(f"  [Regime err] {e}")
    return _btc_regime_cache

# ══════════════════════════════════════════════════════════════════
#  REALISED VOLATILITY & REGIME (Yang-Zhang estimator)
# ══════════════════════════════════════════════════════════════════
def get_vol_regime() -> dict:
    """
    Compute BTC realised volatility using Yang-Zhang estimator on 1h candles.
    Refreshed every 30 minutes alongside the HTF cache.

    Yang-Zhang is preferred over stddev of returns because it:
    1. Uses full OHLC path (not just close-to-close)
    2. Accounts for overnight gaps (open-to-close + close-to-open components)
    3. Is path-dependent — distinguishes trending vol from oscillating vol

    Regime classification (daily vol equivalent):
      LOW:     < 1.5% daily  — calm, thresholds tighter
      NORMAL:  1.5-3.5%      — baseline
      HIGH:    3.5-6.0%      — volatile, thresholds wider
      EXTREME: > 6.0%        — crisis, thresholds much wider

    Returns dict with rv (annualised), daily_rv, regime, and multipliers
    for each threshold that should scale with volatility.
    """
    global _vol_cache
    if time.time() - _vol_cache["ts"] < 1800:
        return _vol_cache
    try:
        ohlcv = _ex.fetch_ohlcv("BTC/USDT:USDT", "1h", limit=48)
        if len(ohlcv) < 24:
            return _vol_cache

        window = min(24, len(ohlcv))
        bars   = ohlcv[-window:]

        # Yang-Zhang components
        log_oc, log_co, rs_sum = [], [], 0.0
        for i, b in enumerate(bars):
            o, h, l, c = b[1], b[2], b[3], b[4]
            log_oc.append(math.log(c / o) if o > 0 else 0)
            if i > 0:
                prev_c = bars[i-1][4]
                log_co.append(math.log(o / prev_c) if prev_c > 0 else 0)
            # Rogers-Satchell (intrabar path)
            if h > 0 and l > 0 and c > 0 and o > 0:
                rs_sum += (math.log(h/c) * math.log(h/o) +
                           math.log(l/c) * math.log(l/o))

        n = window
        if len(log_co) < 2:
            return _vol_cache

        var_oc = sum(x**2 for x in log_oc) / (n - 1)
        var_co = sum(x**2 for x in log_co) / (len(log_co) - 1)
        rs     = rs_sum / n
        k      = 0.34 / (1.34 + (n + 1) / max(n - 1, 1))

        yz_var   = var_co + k * var_oc + (1 - k) * rs
        rv_ann   = math.sqrt(max(yz_var, 0) * 8760)   # annualised (8760 hours/year)
        rv_daily = rv_ann / math.sqrt(365)

        # Regime classification
        if   rv_daily < 0.015: regime = "LOW"
        elif rv_daily < 0.035: regime = "NORMAL"
        elif rv_daily < 0.060: regime = "HIGH"
        else:                  regime = "EXTREME"

        # Threshold multipliers — scale gates relative to NORMAL baseline
        # Extension: needs to be wider in high vol (1.5% is noise when BTC moves 5%/day)
        # OB: needs to be stricter in high vol (OB swings wildly during crashes)
        # Cascade USD: needs to be larger in high vol (more $ flows through normally)
        # Vol spike: needs to be larger in high vol (baseline volume already elevated)
        mult = {
            "LOW":     {"extension": 0.70, "ob": 0.80, "cascade_usd": 0.60, "vol_spike": 0.80},
            "NORMAL":  {"extension": 1.00, "ob": 1.00, "cascade_usd": 1.00, "vol_spike": 1.00},
            "HIGH":    {"extension": 1.50, "ob": 1.25, "cascade_usd": 1.60, "vol_spike": 1.30},
            "EXTREME": {"extension": 2.50, "ob": 1.50, "cascade_usd": 2.50, "vol_spike": 1.60},
        }[regime]

        _vol_cache = {
            "rv":          round(rv_ann, 4),
            "daily_rv":    round(rv_daily, 4),
            "regime":      regime,
            "multipliers": mult,
            "ts":          time.time(),
        }
        print(f"  [VOL] Regime: {regime} | Daily RV: {rv_daily*100:.2f}% | "
              f"Ann RV: {rv_ann*100:.1f}% | "
              f"ext×{mult['extension']:.2f} ob×{mult['ob']:.2f} "
              f"casc×{mult['cascade_usd']:.2f} vol×{mult['vol_spike']:.2f}")

    except Exception as e:
        print(f"  [VOL err] {e}")
    return _vol_cache


def get_scaled_thresholds() -> dict:
    """
    Return all threshold values scaled to the current volatility regime.
    Called once per signal check so gates always use regime-appropriate values.
    """
    vol   = get_vol_regime()
    mult  = vol["multipliers"]
    return {
        # G2 — HTF extension
        "htf_extension":  HTF_EXTENSION_PCT * mult["extension"],
        # G1 — OB imbalance (tighter in high vol = higher threshold needed)
        "ob_min":         OB_IMBALANCE_MIN  * mult["ob"],
        # G6 — Volume spike
        "vol_spike_mult": VOL_SPIKE_MULT    * mult["vol_spike"],
        # Cascade USD threshold
        "cascade_usd":    75_000            * mult["cascade_usd"],
        # Raw regime for logging
        "regime":         vol["regime"],
        "daily_rv_pct":   round(vol["daily_rv"] * 100, 2),
    }

# ══════════════════════════════════════════════════════════════════
#  HTF BIAS (1h EMA20 + RSI — refreshed every 30 min)
# ══════════════════════════════════════════════════════════════════
def get_htf_bias() -> dict:
    """
    BTC 1h trend context for reversal hunting. Refreshed every 30 minutes.

    BULLISH bias = above 1h EMA20 → hunt SHORTs (fade the pump)
    BEARISH bias = below 1h EMA20 → hunt LONGs  (fade the dump)
    NEUTRAL      = within 0.3% of EMA20 → skip (no clear trend to fade)

    RSI thresholds are strict (>65 / <35) to ensure we're only fading
    genuinely overbought/oversold conditions, not normal mid-trend moves.
    Extension (≥1.5%) ensures the move is meaningful enough to reverse.
    """
    global _htf_cache
    if time.time() - _htf_cache["ts"] < 1800:
        return _htf_cache
    try:
        ohlcv  = _ex.fetch_ohlcv("BTC/USDT:USDT", "1h", limit=50)
        if len(ohlcv) < 26:
            return _htf_cache
        closes = [k[4] for k in ohlcv]
        price  = closes[-1]

        # EMA20
        k_ema = 2 / 21
        ema   = sum(closes[:20]) / 20
        for c in closes[20:]:
            ema = c * k_ema + ema * (1 - k_ema)

        # RSI14
        gains = [max(closes[i] - closes[i-1], 0) for i in range(-14, 0)]
        losses= [max(closes[i-1] - closes[i], 0) for i in range(-14, 0)]
        avg_g = sum(gains) / 14
        avg_l = sum(losses) / 14
        rsi   = 100 - (100 / (1 + avg_g / avg_l)) if avg_l > 0 else 50.0

        dist_pct = (price - ema) / ema
        if   dist_pct >  0.003: bias = "BULLISH"
        elif dist_pct < -0.003: bias = "BEARISH"
        else:                   bias = "NEUTRAL"
        extended = abs(dist_pct) >= HTF_EXTENSION_PCT

        _htf_cache = {
            "bias": bias, "extended": extended,
            "rsi": round(rsi, 1), "ema20": round(ema, 2),
            "price": round(price, 2), "dist_pct": round(dist_pct, 4),
            "ts": time.time()
        }
        print(f"  [HTF] BTC ${price:,.0f} | EMA20 ${ema:,.0f} | "
              f"dist {dist_pct*100:+.2f}% | RSI {rsi:.0f} | "
              f"{bias} | Extended:{extended}")
    except Exception as e:
        print(f"  [HTF err] {e}")
    return _htf_cache

# ══════════════════════════════════════════════════════════════════
#  NEWS BLACKOUT
# ══════════════════════════════════════════════════════════════════
def _fetch_news_events() -> list:
    api_key = os.getenv("FINNHUB_API_KEY", "")
    if not api_key:
        now = datetime.now(timezone.utc)
        events = []
        for month, day, hour, minute, label, pre_min, post_min in _NEWS_FALLBACK:
            try:
                dt = datetime(now.year, month, day, hour, minute, tzinfo=timezone.utc)
                events.append({"dt": dt, "label": label,
                               "pre_min": pre_min, "post_min": post_min})
            except ValueError:
                pass
        print(f"  [News] No FINNHUB_API_KEY — {len(events)} hardcoded events")
        return events
    try:
        now       = datetime.now(timezone.utc)
        date_from = now.strftime("%Y-%m-%d")
        date_to   = (now + timedelta(days=7)).strftime("%Y-%m-%d")
        r = requests.get("https://finnhub.io/api/v1/calendar/economic",
                         params={"from": date_from, "to": date_to, "token": api_key},
                         timeout=10)
        events = []
        for e in r.json().get("economicCalendar", []):
            if e.get("country", "").upper() != "US": continue
            if int(e.get("impact", 0) or 0) < 3: continue
            try:
                dt    = datetime.fromisoformat(e["time"].replace("Z", "+00:00"))
                label = e.get("event", "Unknown")
                is_fomc = any(kw in label.lower() for kw in _FOMC_KEYWORDS)
                events.append({"dt": dt, "label": label,
                               "pre_min": 15, "post_min": 30 if is_fomc else 10})
            except: continue
        print(f"  [News] Fetched {len(events)} high-impact US events from FinnHub")
        return events
    except Exception as e:
        print(f"  [News] FinnHub failed: {e} — hardcoded fallback")
        return _fetch_news_events()

def _refresh_news_cache():
    global _news_cache
    if time.time() - _news_cache["ts"] < 21600:
        return
    try:
        events = _fetch_news_events()
    except:
        events = []
    _news_cache = {"events": events, "ts": time.time()}
    print(f"  [News] Cache refreshed — {len(events)} events")

def is_news_blackout() -> tuple:
    _refresh_news_cache()
    now = datetime.now(timezone.utc)
    for ev in _news_cache["events"]:
        diff = (now - ev["dt"]).total_seconds() / 60
        if -ev["pre_min"] <= diff <= ev["post_min"]:
            direction = f"in {abs(diff):.0f}min" if diff < 0 else f"{diff:.0f}min ago"
            return True, f"{ev['label']} {direction}"
    return False, ""

# ══════════════════════════════════════════════════════════════════
#  ML
# ══════════════════════════════════════════════════════════════════
def load_ml_models():
    global _long_model, _short_model, _long_meta, _short_meta
    try:
        import pickle
        base = os.path.dirname(os.path.abspath(__file__))
        for mode in ["long", "short"]:
            paths = [
                # live_*_model.pkl = retrained on real signal data — AUC is comparable
                (os.path.join(MODELS_DIR, f"live_{mode}_model.pkl"), False),
                # legacy paths = OHLCV historical models — different features, AUC not comparable
                (os.path.join(MODELS_DIR, f"{mode}_model.pkl"),      True),
                (os.path.join(base, "models", f"{mode}_model.pkl"),  True),
            ]
            for p, is_legacy in paths:
                if os.path.exists(p):
                    with open(p, "rb") as f:
                        d = pickle.load(f)
                    model = d["model"]
                    meta  = d.get("meta", {})
                    # Tag legacy models — their AUC was computed on OHLCV features
                    # and cannot be used as a baseline for the live signal model
                    if is_legacy:
                        meta = dict(meta)
                        meta["is_legacy"] = True
                        meta["auc"]       = 0.0  # zero out so retrain competes vs floor only
                    if mode == "long":
                        _long_model = model; _long_meta = meta
                    else:
                        _short_model = model; _short_meta = meta
                    n   = meta.get("n_trades", meta.get("n_samples", "?"))
                    auc = d.get("meta", {}).get("auc", 0)
                    tag = " [LEGACY — OHLCV features]" if is_legacy else " [LIVE]"
                    print(f"✅ {mode.title()} ML loaded ({n} samples, AUC={auc:.3f}){tag}")
                    break
        if not _long_model and not _short_model:
            print("⚠️  No ML models — scanning without ML filter")
    except Exception as e:
        print(f"⚠️  ML load error: {e}")

def ml_score(direction: str, features: dict) -> float:
    model = _long_model if direction == "LONG" else _short_model
    meta  = _long_meta  if direction == "LONG" else _short_meta
    if model is None: return 0.5
    try:
        feat_order = meta.get("features", ML_FEATURES)
        X = np.array([[features.get(f, 0.0) for f in feat_order]], dtype=np.float32)
        return float(model.predict_proba(X)[0][1])
    except: return 0.5

def retrain_ml(db_path, models_dir, mode):
    try:
        import pandas as pd
        from xgboost import XGBClassifier
        from sklearn.model_selection import cross_val_score
        from sklearn.calibration import CalibratedClassifierCV
        import pickle

        conn = sqlite3.connect(db_path)
        df   = pd.read_sql(f"SELECT * FROM signals WHERE {_ML_ROWS_SQL}", conn)
        conn.close()

        if len(df) < ML_MIN_SAMPLES:
            print(f"  [ML] Need {ML_MIN_SAMPLES - len(df)} more trades to retrain")
            return

        # Use only features that exist in the table
        available = [f for f in ML_FEATURES if f in df.columns]
        X = df[available].fillna(0).values
        y = (df["outcome"] == "WIN").astype(int).values
        pos_w = (y == 0).sum() / max((y == 1).sum(), 1)

        base_m = XGBClassifier(n_estimators=300, max_depth=5,
                               learning_rate=0.05,
                               scale_pos_weight=pos_w,
                               subsample=0.8, colsample_bytree=0.8,
                               eval_metric="auc", random_state=42)
        scores = cross_val_score(base_m, X, y, cv=5, scoring="roc_auc")
        auc    = scores.mean()
        print(f"  [ML] AUC={auc:.3f} on {len(df)} trades | features: {available}")

        # Get current model's AUC for comparison
        current_meta = _long_meta if mode == "LONG" else _short_meta
        current_auc  = current_meta.get("auc", 0.0)
        auc_improvement = auc - current_auc
        is_legacy = current_meta.get("is_legacy", False)
        is_first  = (current_auc == 0 or is_legacy)

        # First live model uses a lower floor (0.52) — at 100 trades the confidence
        # interval is ±0.08, so 0.546 vs 0.55 is statistical noise, not real difference.
        # Subsequent models require 0.55 floor + 0.02 improvement over current deployed model.
        MIN_AUC_FLOOR       = 0.52 if is_first else 0.55
        MIN_AUC_IMPROVEMENT = 0.02

        baseline_label = "none (first live model)" if current_auc == 0 else (
                         "legacy OHLCV — ignored" if is_legacy else f"{current_auc:.3f}")
        print(f"  [ML] Baseline AUC: {baseline_label} | New AUC: {auc:.3f} | "
              f"Improvement needed: +{MIN_AUC_IMPROVEMENT}")

        if auc < MIN_AUC_FLOOR:
            print(f"  [ML] AUC {auc:.3f} below floor {MIN_AUC_FLOOR} — keeping existing model")
        elif not is_legacy and current_auc > 0 and auc_improvement < MIN_AUC_IMPROVEMENT:
            print(f"  [ML] Improvement {auc_improvement:+.3f} < {MIN_AUC_IMPROVEMENT} required "
                  f"— keeping existing model (no regression)")
        else:
            # First live model, or legacy baseline (compare vs floor only),
            # or genuinely better than current live model
            reason = ("first live model" if current_auc == 0 or is_legacy
                      else f"+{auc_improvement:.3f} improvement")
            cal = CalibratedClassifierCV(base_m, cv=5, method="isotonic")
            cal.fit(X, y)
            path = os.path.join(models_dir, f"live_{mode.lower()}_model.pkl")
            with open(path, "wb") as f:
                pickle.dump({"model": cal, "meta": {
                    "features": available, "n_trades": len(df), "auc": auc,
                    "trained_at": datetime.now(timezone.utc).isoformat(),
                }}, f)
            if mode == "LONG":
                globals()["_long_model"]  = cal
                globals()["_long_meta"]   = {"features": available, "auc": auc}
            else:
                globals()["_short_model"] = cal
                globals()["_short_meta"]  = {"features": available, "auc": auc}
            print(f"  [ML] ✅ Model deployed ({reason})")
            tg(f"🧠 <b>ML Updated [{mode}]</b>\n"
               f"Trades: {len(df)} | AUC: {auc:.3f} ({reason})\n"
               f"Features: {len(available)}")
    except Exception as e:
        print(f"  [ML retrain err] {e}")

# ══════════════════════════════════════════════════════════════════
#  SCANNER
# ══════════════════════════════════════════════════════════════════
class Scanner:
    def __init__(self):
        init_db()
        self.cooldowns          = {}  # normal signal cooldowns
        self.cascade_cooldowns  = {}  # cascade fast-path cooldowns
        self.cycle        = 0
        self.last_train   = 0
        self.last_summary = 0
        self.executors    = []
        self._init_exec()
        for ex in self.executors:
            ex.close_callbacks.append(self._on_trade_closed)
        self._attach_recovered_trades()
        load_ml_models()

    def _init_exec(self):
        try:
            from trade_executor import TradeExecutor
            for account in _ACCOUNTS:
                try:
                    self.executors.append(TradeExecutor(account))
                    print(f"✅ Executor connected [{MODE} mode] — {account.label}")
                except Exception as e:
                    print(f"⚠️  Executor [{account.label}]: {e}")
        except Exception as e:
            print(f"⚠️  Executor: {e}")

    def _cool(self, sym):
        """True if symbol is in cooldown for the normal reversal path."""
        return time.time() - self.cooldowns.get(sym, 0) < COOLDOWN_S

    def _cascade_cool(self, sym):
        """
        True if symbol is in cooldown for the cascade fast-path.
        Uses a file-based cooldown so restarts don't reset it.
        Prevents re-entering a cascade trade immediately after a restart.
        """
        # Check in-memory first (fast)
        if time.time() - self.cascade_cooldowns.get(sym, 0) < CASCADE_COOLDOWN_S:
            return True
        # Check file-based cooldown (survives restarts)
        try:
            path = os.path.join(_DATA_DIR, f"cascade_cd_{sym}.json")
            if os.path.exists(path):
                with open(path) as f:
                    data = json.load(f)
                if time.time() - data.get("ts", 0) < CASCADE_COOLDOWN_S:
                    return True
        except: pass
        return False

    def _set_cascade_cooldown(self, sym):
        """Set both in-memory and file-based cascade cooldown."""
        self.cascade_cooldowns[sym] = time.time()
        try:
            path = os.path.join(_DATA_DIR, f"cascade_cd_{sym}.json")
            with open(path, "w") as f:
                json.dump({"ts": time.time(), "sym": sym}, f)
        except: pass

    def _write_active(self, sym, direction):
        try:
            path = os.path.join(_DATA_DIR, f"active_{sym}.json")
            with open(path, "w") as f:
                json.dump({"direction": direction, "ts": time.time(), "mode": MODE}, f)
        except: pass

    # ── GATE PIPELINE ──────────────────────────────────────────────
    def check_cascade(self, symbol: str):
        """
        CASCADE FAST-PATH — separate entry logic for liquidation cascade signals.

        A liquidation cascade is evidence that a reversal IS happening, not
        just that conditions are right for one. It bypasses gates that are
        designed as timing/confirmation filters because the cascade itself
        provides that confirmation.

        Gates KEPT:
          - News blackout (never trade into unpredictable news spikes)
          - HTF directional bias (still need BEARISH for longs, BULLISH for shorts)
            Extension requirement DROPPED — cascades happen at inflection points
            not just at extreme extensions
          - Funding rate (crowding context remains relevant)
          - ML gate (when active, model should score cascades appropriately)

        Gates BYPASSED:
          - G1 OB imbalance (cascade fills = OB distorted during the event)
          - G3 per-coin RSI (cascade IS the exhaustion event)
          - G4 large trades (cascade detection already measures this)
          - G6 volume spike (cascade volume already captured)
          - G7 rejection wick (wick forms after entry window has passed)

        SL: placed at cascade extreme (lowest low / highest high of the
            cascade window) + ATR buffer — the actual structural invalidation.
        TP: structure-based same as normal path.
        Score: starts at 7.0 base (vs 5.0 normal) — cascade is already
               high conviction before other factors.
        """
        try:
            # Must have active cascade cached for this symbol
            liq_data = _liq_cache.get(symbol, {})
            if not liq_data.get("cascade", False):
                return None

            # Cascade cooldown — 30min between cascade entries per symbol
            last_cascade = self.cascade_cooldowns.get(symbol, 0)
            if time.time() - last_cascade < CASCADE_COOLDOWN_S:
                return None

            # Determine direction from cascade type
            if MODE == "LONG":
                # Sell cascade (short liqs) → go LONG
                if not liq_data.get("sell_cascade", False):
                    return None
                direction  = "LONG"
                cascade_usd= liq_data.get("sell_vol_2m", 0)
                cascade_n  = liq_data.get("sell_count_2m", 0)
            else:
                # Buy cascade (long liqs) → go SHORT
                if not liq_data.get("buy_cascade", False):
                    return None
                direction  = "SHORT"
                cascade_usd= liq_data.get("buy_vol_2m", 0)
                cascade_n  = liq_data.get("buy_count_2m", 0)

            print(f"  [{symbol}] 🚨 CASCADE fast-path: {direction} "
                  f"| {cascade_n} trades ${cascade_usd:,.0f}")

            # ── News blackout (always enforced) ──────────────────
            blocked, reason = is_news_blackout()
            if blocked:
                print(f"  [{symbol}] ❌ CASCADE blocked: news {reason}")
                return None

            # ── HTF directional check (no extension required) ────
            # Cascade entries allowed when HTF is directionally aligned
            # even if price isn't yet extended ≥1.5% from EMA20.
            # NEUTRAL HTF = no clear trend = too risky even for a cascade.
            htf  = get_htf_bias()
            bias = htf["bias"]
            rsi  = htf["rsi"]

            if bias == "NEUTRAL":
                print(f"  [{symbol}] ❌ CASCADE blocked: HTF neutral — "
                      f"no direction to fade into")
                return None
            if direction == "LONG" and bias != "BEARISH":
                print(f"  [{symbol}] ❌ CASCADE blocked: HTF {bias} — "
                      f"LONG cascade needs BEARISH bias")
                return None
            if direction == "SHORT" and bias != "BULLISH":
                print(f"  [{symbol}] ❌ CASCADE blocked: HTF {bias} — "
                      f"SHORT cascade needs BULLISH bias")
                return None

            # RSI bounds — cascade still requires meaningful exhaustion.
            # Without this, cascades fire at RSI 61 (just trending, not overbought).
            # SHORT cascade: RSI must be ≥70 (genuinely overbought, not just bullish)
            # LONG cascade:  RSI must be ≤30 (genuinely oversold, not just bearish)
            # These are looser than the normal path (65/35) to allow cascade
            # entries slightly earlier, but still require real exhaustion.
            CASCADE_RSI_OB = 70.0
            CASCADE_RSI_OS = 30.0
            if direction == "SHORT" and rsi < CASCADE_RSI_OB:
                print(f"  [{symbol}] ❌ CASCADE blocked: RSI {rsi:.0f} < {CASCADE_RSI_OB:.0f} "
                      f"— not overbought enough for cascade short")
                return None
            if direction == "LONG" and rsi > CASCADE_RSI_OS:
                print(f"  [{symbol}] ❌ CASCADE blocked: RSI {rsi:.0f} > {CASCADE_RSI_OS:.0f} "
                      f"— not oversold enough for cascade long")
                return None
            print(f"  [{symbol}] ✅ CASCADE HTF: {bias} RSI:{rsi:.0f} "
                  f"(extension not required, RSI confirms exhaustion)")

            # ── Funding rate ─────────────────────────────────────
            funding = get_funding(symbol)
            if direction == "LONG" and funding > FUNDING_MAX_LONG:
                print(f"  [{symbol}] ❌ CASCADE blocked: funding "
                      f"{funding:.5f} > {FUNDING_MAX_LONG}")
                return None
            if direction == "SHORT" and funding < FUNDING_MIN_SHORT:
                print(f"  [{symbol}] ❌ CASCADE blocked: funding "
                      f"{funding:.5f} < {FUNDING_MIN_SHORT}")
                return None
            print(f"  [{symbol}] ✅ CASCADE funding: {funding:.5f}")

            # ── Get OHLCV data for price, ATR, sweep, coin RSI ──
            coin_data = get_ohlcv_analysis(symbol, "15m", limit=60)
            if not coin_data:
                print(f"  [{symbol}] ❌ CASCADE: OHLCV fetch failed")
                return None

            # ── Per-coin RSI confirmation for cascade ─────────────
            # The cascade fast-path is designed for macro liquidation
            # events where BTC RSI confirms extreme exhaustion. In these
            # conditions, individual coin 15m RSI lags significantly —
            # coins need many more candles to compress after a sharp crash.
            #
            # Thresholds scale with BTC RSI extremity:
            #   BTC RSI ≤ 20 (extreme crash):   coin ≤ 50 (just not OB)
            #   BTC RSI ≤ 25 (severe):           coin ≤ 42
            #   BTC RSI ≤ 30 (borderline):       coin ≤ 38
            #   BTC RSI ≥ 80 (extreme pump):     coin ≥ 50 (just not OS)
            #   BTC RSI ≥ 75 (overbought):       coin ≥ 58
            #   BTC RSI ≥ 70 (borderline):       coin ≥ 62
            coin_rsi = coin_data.get("rsi", 50.0)
            btc_rsi  = htf.get("rsi", 50.0)

            if direction == "SHORT":
                if   btc_rsi >= 80: CASCADE_COIN_RSI_OB = 50.0
                elif btc_rsi >= 75: CASCADE_COIN_RSI_OB = 58.0
                else:               CASCADE_COIN_RSI_OB = 62.0
                if coin_rsi < CASCADE_COIN_RSI_OB:
                    print(f"  [{symbol}] ❌ CASCADE: Coin RSI {coin_rsi:.0f} < {CASCADE_COIN_RSI_OB:.0f} "
                          f"— not overbought enough (BTC RSI {btc_rsi:.0f})")
                    return None
            else:
                if   btc_rsi <= 20: CASCADE_COIN_RSI_OS = 50.0
                elif btc_rsi <= 25: CASCADE_COIN_RSI_OS = 42.0
                else:               CASCADE_COIN_RSI_OS = 38.0
                if coin_rsi > CASCADE_COIN_RSI_OS:
                    print(f"  [{symbol}] ❌ CASCADE: Coin RSI {coin_rsi:.0f} > {CASCADE_COIN_RSI_OS:.0f} "
                          f"— not oversold enough (BTC RSI {btc_rsi:.0f})")
                    return None
            print(f"  [{symbol}] ✅ CASCADE coin RSI: {coin_rsi:.0f} "
                  f"(BTC RSI {btc_rsi:.0f})")

            atr   = coin_data["atr"]
            price = coin_data["close"]
            if price <= 0:
                try:
                    tick  = _ex.fetch_ticker(_sym(symbol))
                    price = float(tick.get("last", 0) or 0)
                except: pass
            if price <= 0:
                return None

            # ── SL: placed at cascade extreme + ATR buffer ───────
            # The cascade extreme (lowest price during the forced selling /
            # highest price during the forced buying) is the structural
            # invalidation level — if price returns there, reversal failed.
            highs  = coin_data.get("highs", [])
            lows   = coin_data.get("lows",  [])

            # Cascade window: look at last 3 candles (covers ~45min)
            cascade_window = 3
            if direction == "LONG" and len(lows) >= cascade_window:
                cascade_extreme = min(lows[-cascade_window:])
                sl = cascade_extreme - atr * 0.5
            elif direction == "SHORT" and len(highs) >= cascade_window:
                cascade_extreme = max(highs[-cascade_window:])
                sl = cascade_extreme + atr * 0.5
            else:
                # Fallback to ATR-based SL
                sl = price * (1 - ATR_SL_MULT * atr / price) if direction == "LONG"                      else price * (1 + ATR_SL_MULT * atr / price)

            sl_pct = abs(price - sl) / price
            sl_pct = max(SL_PCT_MIN, min(SL_PCT_MAX, sl_pct))
            sl     = price * (1 - sl_pct) if direction == "LONG"                      else price * (1 + sl_pct)

            # ── TP: structure-based ───────────────────────────────
            tp     = get_structure_tp(direction, coin_data, price, atr, actual_sl=sl)
            tp_pct = abs(tp - price) / price

            # Minimum 2:1 R/R — if structure TP is too close, skip
            if tp_pct < sl_pct * 2.0:
                print(f"  [{symbol}] ❌ CASCADE: R/R {tp_pct/sl_pct:.1f}x "
                      f"< 2.0x — structure TP too close, skipping")
                return None

            # ── Sweep detection (informational) ──────────────────
            swept, sweep_level, sweep_reason = check_sweep(direction, coin_data)
            if swept:
                print(f"  [{symbol}] 🎯 CASCADE + SWEEP: {sweep_reason}")

            # ── ML gate (when active) ─────────────────────────────
            now_h  = datetime.now(timezone.utc).hour
            regime = get_btc_regime()
            features = {
                "ob_ratio":          get_ob(symbol),
                "large_trade_count": cascade_n,
                "large_trade_vol":   cascade_usd,
                "funding":           funding,
                "htf_rsi":           rsi,
                "htf_dist_ema":      htf["dist_pct"],
                "coin_rsi_15m":      coin_data.get("rsi", 50.0),
                "vol_spike_ratio":   coin_data.get("vol_spike", 1.0),
                "wick_ratio":        (coin_data.get("lower_wick_ratio", 0)
                                      if direction == "LONG"
                                      else coin_data.get("upper_wick_ratio", 0)),
                "atr_pct":           coin_data.get("atr_pct", 0.01),
                "hour_utc":          now_h,
                "is_liq_cascade":    1.0,
                "btc_regime":        float(regime["val"]),
                "sweep_found":       1.0 if swept else 0.0,
                "vol_regime":        float({"LOW":0,"NORMAL":1,"HIGH":2,"EXTREME":3}.get(
                                         get_vol_regime().get("regime","NORMAL"), 1)),
            }

            prob  = ml_score(direction, features)
            ml_n  = count_completed()

            if ml_n >= ML_MIN_SAMPLES and (_long_model or _short_model):
                # Slightly lower threshold for cascades — high prior probability
                threshold = 0.48
                if prob < threshold:
                    print(f"  [{symbol}] ❌ CASCADE ML {prob:.3f} < {threshold}")
                    return None

            # ── Score (starts at 7.0 — cascade already high conviction) ──
            score = 7.0  # base higher than normal (5.0)
            score += 1.5  # cascade bonus (same as _compute_score)
            if swept:         score += 1.0
            if cascade_usd >= 200_000: score += 0.5  # very large cascade
            if cascade_n >= 8:         score += 0.3
            score = min(round(score, 1), 10.0)

            # ── Log signal ────────────────────────────────────────
            db_row = {
                "ts": datetime.now(timezone.utc).isoformat(),
                "symbol": symbol, "direction": direction,
                "entry": price, "sl": sl, "tp": tp,
                "atr": round(atr, 6),
                **{k: round(float(v), 6) for k, v in features.items()},
                "ml_prob": round(prob, 4), "score": round(score, 2),
                "outcome": None, "pnl_pct": None, "hold_min": None,
                "source": "CASCADE",
            }
            # Logged by _fire() only once an executor has actually opened it.

            # Set cooldown immediately — before _fire() — so even if
            # execution fails the cascade doesn't immediately re-trigger
            self._set_cascade_cooldown(symbol)
            print(f"  [{symbol}] 🚨 CASCADE ALL CHECKS PASSED 🔥 "
                  f"score={score} sl={sl_pct*100:.2f}% tp={tp_pct*100:.2f}%")

            return {
                "symbol": symbol, "direction": direction,
                "entry": price, "sl": sl, "tp": tp,
                "atr": atr, "sl_pct": sl_pct, "tp_pct": tp_pct,
                "ob_ratio": round(features["ob_ratio"], 2),
                "large_trades": cascade_n,
                "coin_rsi": coin_data.get("rsi", 50.0),
                "htf_rsi": rsi,
                "vol_spike": coin_data.get("vol_spike", 1.0),
                "wick": features["wick_ratio"],
                "funding": round(funding, 5), "ml_prob": round(prob, 3),
                "score": round(score, 2), "is_liq": True,
                "swept": swept, "sweep_level": round(sweep_level, 4),
                "signal_type": "CASCADE",
                "cascade_usd": cascade_usd, "cascade_n": cascade_n,
                "_db_row": db_row,
            }

        except Exception as e:
            print(f"  [{symbol}] cascade check error: {e}")
            import traceback; traceback.print_exc()
            return None

    def check(self, symbol: str):
        try:
            # ── Fetch current volatility regime + scaled thresholds ──
            thresholds = get_scaled_thresholds()
            ob_min_scaled  = thresholds["ob_min"]
            ext_scaled     = thresholds["htf_extension"]
            vol_mult_scaled= thresholds["vol_spike_mult"]
            vol_regime_str = thresholds["regime"]
            vol_regime_int = {"LOW":0,"NORMAL":1,"HIGH":2,"EXTREME":3}.get(vol_regime_str,1)
            # Vol regime is logged by get_vol_regime() on each 30min refresh
            # No need to log it per-coin — would flood Railway with 20 identical lines/cycle

            # ── G1: Order book imbalance (vol-scaled) ─────────────
            ob       = get_ob(symbol)
            is_long  = MODE == "LONG"  and ob >= ob_min_scaled
            is_short = MODE == "SHORT" and ob <= (1 / ob_min_scaled)
            if not is_long and not is_short:
                if VERBOSE:
                    threshold = ob_min_scaled if MODE == "LONG" else round(1/ob_min_scaled, 3)
                    print(f"  [{symbol}] ❌ G1:OB {ob:.2f} "
                          f"(need {'≥' if MODE=='LONG' else '≤'}{threshold:.2f} [{vol_regime_str}])")
                return None
            direction = "LONG" if is_long else "SHORT"
            print(f"  [{symbol}] ✅ G1:OB {ob:.2f} → {direction} [{vol_regime_str}]")

            # ── News blackout ─────────────────────────────────────
            blocked, reason = is_news_blackout()
            if blocked:
                print(f"  [{symbol}] ❌ News: {reason}")
                return None

            # ── G2: HTF Reversal Bias (BTC 1h) ───────────────────
            # SHORT needs BULLISH bias + RSI >65 + extended ≥1.5%
            # LONG  needs BEARISH bias + RSI <35 + extended ≥1.5%
            htf  = get_htf_bias()
            bias = htf["bias"]
            rsi  = htf["rsi"]

            if bias == "NEUTRAL":
                print(f"  [{symbol}] ❌ G2:HTF neutral — no trend to fade")
                return None
            if direction == "SHORT" and bias != "BULLISH":
                print(f"  [{symbol}] ❌ G2:HTF {bias} — SHORT needs BULLISH")
                return None
            if direction == "LONG" and bias != "BEARISH":
                print(f"  [{symbol}] ❌ G2:HTF {bias} — LONG needs BEARISH")
                return None
            if abs(htf["dist_pct"]) < ext_scaled:
                print(f"  [{symbol}] ❌ G2:HTF dist {htf['dist_pct']*100:+.2f}% "
                      f"— need ≥{ext_scaled*100:.2f}% [{vol_regime_str}]")
                return None
            if direction == "SHORT" and rsi < HTF_RSI_OB:
                print(f"  [{symbol}] ❌ G2:HTF RSI {rsi:.0f} — SHORT needs >{HTF_RSI_OB:.0f}")
                return None
            if direction == "LONG" and rsi > HTF_RSI_OS:
                print(f"  [{symbol}] ❌ G2:HTF RSI {rsi:.0f} — LONG needs <{HTF_RSI_OS:.0f}")
                return None
            print(f"  [{symbol}] ✅ G2:HTF {bias} | dist {htf['dist_pct']*100:+.2f}% | RSI {rsi:.0f}")

            # ── G3: Per-coin RSI confirmation (5m primary, 15m structural) ──
            # 5m RSI is 3x more responsive than 15m — catches exhaustion
            # earlier and reduces lag between signal and entry.
            # 15m data is still fetched for ATR, swing levels, wick, vol.
            coin_data = get_ohlcv_analysis(symbol, "15m", limit=60)
            if not coin_data:
                print(f"  [{symbol}] ❌ G3:OHLCV fetch failed")
                return None

            # Fetch 5m + 1m confirmation data
            mtf = get_mtf_analysis(symbol, direction)
            coin_rsi = mtf["rsi_5m"]  # use 5m RSI as primary confirmation

            if direction == "SHORT" and coin_rsi < COIN_RSI_OB:
                print(f"  [{symbol}] ❌ G3:Coin RSI(5m) {coin_rsi:.0f} — SHORT needs >{COIN_RSI_OB:.0f}")
                return None
            if direction == "LONG" and coin_rsi > COIN_RSI_OS:
                print(f"  [{symbol}] ❌ G3:Coin RSI(5m) {coin_rsi:.0f} — LONG needs <{COIN_RSI_OS:.0f}")
                return None
            print(f"  [{symbol}] ✅ G3:Coin RSI(5m) {coin_rsi:.0f}")

            # ── G4: Large trades (orderflow confirmation) ─────────
            # Informed money flowing in the reversal direction.
            # For SHORT reversal: large SELL trades appearing into strength
            # For LONG reversal: large BUY trades appearing into weakness
            lt   = get_large_trades(symbol)
            lt_n = lt["sell_count"] if direction == "SHORT" else lt["buy_count"]
            lt_v = lt["sell_vol"]   if direction == "SHORT" else lt["buy_vol"]
            if lt_n < LARGE_TRADE_COUNT:
                opp_n = lt["buy_count"] if direction == "SHORT" else lt["sell_count"]
                print(f"  [{symbol}] ❌ G4:LT {lt_n} "
                      f"({'sells' if direction=='SHORT' else 'buys'}), "
                      f"need {LARGE_TRADE_COUNT} (opposite: {opp_n})")
                return None
            print(f"  [{symbol}] ✅ G4:LT {lt_n} trades ${lt_v:,.0f}")

            # ── G5: Funding rate ──────────────────────────────────
            # Crowded longs = positive funding = good for shorts
            # Crowded shorts = negative funding = good for longs
            funding = get_funding(symbol)
            if direction == "LONG" and funding > FUNDING_MAX_LONG:
                print(f"  [{symbol}] ❌ G5:Funding {funding:.5f} > {FUNDING_MAX_LONG} (crowded long)")
                return None
            if direction == "SHORT" and funding < FUNDING_MIN_SHORT:
                print(f"  [{symbol}] ❌ G5:Funding {funding:.5f} < {FUNDING_MIN_SHORT} (crowded short)")
                return None
            print(f"  [{symbol}] ✅ G5:Funding {funding:.5f}")

            # ── G6: Volume spike ──────────────────────────────────
            # Signal candle must have elevated volume — confirms
            # that institutional participants are actually involved.
            # ── G6: Volume spike (5m — more responsive than 15m) ─────
            # Use 5m vol spike for timing confirmation. 15m vol spike
            # already happened 15 minutes ago — 5m catches institutional
            # participation on the current candle.
            vol_spike = mtf["vol_spike_5m"]
            if vol_spike < vol_mult_scaled:
                print(f"  [{symbol}] ❌ G6:Vol spike(5m) {vol_spike:.2f}x < {vol_mult_scaled:.2f}x [{vol_regime_str}]")
                return None
            print(f"  [{symbol}] ✅ G6:Vol spike(5m) {vol_spike:.2f}x [{vol_regime_str}]")

            # ── G7: Rejection wick (5m — faster than 15m) ────────
            # 5m wick confirms the rejection is happening NOW, not
            # 15 minutes ago when the 15m candle started forming.
            wick_ratio = (mtf["upper_wick_5m"] if direction == "SHORT"
                         else mtf["lower_wick_5m"])
            if wick_ratio < WICK_MIN_RATIO:
                print(f"  [{symbol}] ❌ G7:Wick(5m) {wick_ratio:.2f} < {WICK_MIN_RATIO} "
                      f"({'upper' if direction=='SHORT' else 'lower'} wick too small)")
                return None
            print(f"  [{symbol}] ✅ G7:Wick(5m) {wick_ratio:.2f} "
                  f"({'upper' if direction=='SHORT' else 'lower'})")

            # ── G7c: 1m momentum confirmation ─────────────────────
            # Require at least 2 of last 3 closed 1m candles to move
            # in the reversal direction. Confirms the move has started —
            # not just that conditions are ripe for it.
            # Non-blocking on API error (falls back gracefully).
            if mtf["ok"]:
                if not mtf["momentum_1m"]:
                    print(f"  [{symbol}] ❌ G7c:1m momentum {mtf['momentum_score']}/3 "
                          f"— need ≥2 {'bearish' if direction=='SHORT' else 'bullish'} candles")
                    return None
                print(f"  [{symbol}] ✅ G7c:1m momentum {mtf['momentum_score']}/3 "
                      f"({'SHORT' if direction=='SHORT' else 'LONG'} confirmed)")

            # ── Liquidation cascade (bonus signal, not gate) ──────
            is_liq = get_liquidation_cascade(symbol)
            if is_liq:
                print(f"  [{symbol}] 🚨 Liquidation cascade detected — high conviction!")

            # ── G7b: Liquidity Sweep (SMOG) ──────────────────────
            # Has price just grabbed liquidity above/below a swing level
            # and reversed? This is the highest-quality reversal confirmation
            # in Smart Money Concepts — stops hunted, breakout traders trapped.
            # Non-blocking: logs result but doesn't filter out non-sweep signals.
            # Sweep adds +1.0 to score; absence is noted but not penalised.
            # Rationale: sweep is ideal but overextended exhaustion reversals
            # without a textbook sweep are still valid setups.
            swept, sweep_level, sweep_reason = check_sweep(direction, coin_data)
            if swept:
                print(f"  [{symbol}] 🎯 SWEEP: {sweep_reason}")
            else:
                print(f"  [{symbol}] ℹ️  No sweep: {sweep_reason}")

            # ── Compute adaptive SL/TP ────────────────────────────
            # SL: ATR-based, placed just beyond the sweep level when
            #     a sweep occurred (tighter, more precise invalidation)
            # TP: structure-based (opposing swing level) when available,
            #     ATR-based fallback otherwise
            atr   = coin_data["atr"]
            price = coin_data["close"]
            if price <= 0:
                try:
                    tick  = _ex.fetch_ticker(_sym(symbol))
                    price = float(tick.get("last", 0) or 0)
                except: pass

            # SL placement
            if swept and sweep_level > 0:
                # Place SL just beyond the sweep level — the exact
                # invalidation point. If price returns there, thesis is wrong.
                buffer = atr * 0.3  # small buffer beyond sweep level
                if direction == "LONG":
                    sl = sweep_level - buffer
                else:
                    sl = sweep_level + buffer
                sl_pct = abs(price - sl) / price
                # Enforce hard limits even with sweep-based SL
                sl_pct = max(SL_PCT_MIN, min(SL_PCT_MAX, sl_pct))
                sl     = price * (1 - sl_pct) if direction == "LONG"                          else price * (1 + sl_pct)
            else:
                # No sweep — standard ATR-based SL
                sl_raw = atr * ATR_SL_MULT
                sl_pct = max(SL_PCT_MIN, min(SL_PCT_MAX, sl_raw / price))
                sl     = price * (1 - sl_pct) if direction == "LONG"                          else price * (1 + sl_pct)

            # TP placement — structure-aware
            tp     = get_structure_tp(direction, coin_data, price, atr, actual_sl=sl)
            tp_pct = abs(tp - price) / price

            # ── ML gate ───────────────────────────────────────────
            now_h   = datetime.now(timezone.utc).hour
            regime  = get_btc_regime()
            features = {
                "ob_ratio":          ob,
                "large_trade_count": lt_n,
                "large_trade_vol":   lt_v,
                "funding":           funding,
                "htf_rsi":           rsi,
                "htf_dist_ema":      htf["dist_pct"],
                "coin_rsi_15m":      coin_rsi,
                "vol_spike_ratio":   vol_spike,
                "wick_ratio":        wick_ratio,
                "atr_pct":           coin_data.get("atr_pct", 0.01),
                "hour_utc":          now_h,
                "is_liq_cascade":    1.0 if is_liq else 0.0,
                "btc_regime":        float(regime["val"]),
                "sweep_found":       1.0 if swept else 0.0,
                "vol_regime":        float({"LOW":0,"NORMAL":1,"HIGH":2,"EXTREME":3}.get(
                                         get_vol_regime().get("regime","NORMAL"), 1)),
            }

            prob  = ml_score(direction, features)
            ml_n  = count_completed()
            score = self._compute_score(features, is_liq, prob, ml_n,
                                         swept=swept)

            if ml_n >= ML_MIN_SAMPLES and (_long_model or _short_model):
                threshold = 0.52  # slightly above coin flip — model calibrated
                if prob < threshold:
                    print(f"  [{symbol}] ❌ G8:ML {prob:.3f} < {threshold}")
                    return None
                print(f"  [{symbol}] ✅ G8:ML {prob:.3f} — ALL GATES PASSED 🔥 score={score:.1f}")
            else:
                print(f"  [{symbol}] ⏭ G8:ML warming ({ml_n}/{ML_MIN_SAMPLES}) "
                      f"— ALL GATES PASSED 🔥 score={score:.1f}")

            # ── Log signal ────────────────────────────────────────
            db_row = {
                "ts": datetime.now(timezone.utc).isoformat(),
                "symbol": symbol, "direction": direction,
                "entry": price, "sl": sl, "tp": tp,
                "atr": round(atr, 6),
                **{k: round(float(v), 6) for k, v in features.items()},
                "ml_prob": round(prob, 4), "score": round(score, 2),
                "outcome": None, "pnl_pct": None, "hold_min": None,
                "source": "REVERSAL",
            }
            # Logged by _fire() only once an executor has actually opened it.

            return {
                "symbol": symbol, "direction": direction,
                "entry": price, "sl": sl, "tp": tp,
                "atr": atr, "sl_pct": sl_pct, "tp_pct": tp_pct,
                "ob_ratio": round(ob, 2), "large_trades": lt_n,
                "coin_rsi": coin_rsi, "htf_rsi": rsi,
                "vol_spike": round(vol_spike, 2), "wick": round(wick_ratio, 2),
                "funding": round(funding, 5), "ml_prob": round(prob, 3),
                "score": round(score, 2), "is_liq": is_liq,
                "swept": swept, "sweep_level": round(sweep_level, 4),
                "_db_row": db_row,
            }

        except Exception as e:
            print(f"  [{symbol}] check error: {e}")
            import traceback; traceback.print_exc()
            return None

    def _compute_score(self, features: dict, is_liq: bool,
                       ml_prob: float, ml_n: int,
                       swept: bool = False) -> float:
        """
        Composite signal score 0–10. Higher = more conviction.
        Used for position sizing and Telegram display.
        """
        score = 5.0  # base

        # OB strength
        ob = features.get("ob_ratio", 1.0)
        if   ob >= 3.0 or ob <= 0.33: score += 1.5
        elif ob >= 2.5 or ob <= 0.40: score += 1.0
        elif ob >= 2.0 or ob <= 0.50: score += 0.5

        # BTC RSI extremity
        rsi = features.get("htf_rsi", 50)
        if   rsi >= 75 or rsi <= 25: score += 1.0
        elif rsi >= 70 or rsi <= 30: score += 0.5

        # Volume spike
        vs = features.get("vol_spike_ratio", 1.0)
        if   vs >= 3.0: score += 1.0
        elif vs >= 2.0: score += 0.5

        # Liquidity sweep (SMOG)
        if swept: score += 1.0

        # Liquidation cascade
        if is_liq: score += 1.5

        # ML boost (only when trained)
        if ml_n >= ML_MIN_SAMPLES:
            if   ml_prob >= 0.70: score += 0.5
            elif ml_prob >= 0.60: score += 0.25

        return min(round(score, 1), 10.0)

    def _fire(self, sig: dict):
        self.cooldowns[sig["symbol"]] = time.time()
        if REVERSAL_MODE != "live":
            # Paper: log + score the signal, place no orders.
            self._record_signal(sig.get("_db_row"),
                                sig["symbol"].replace("USDT", "/USDT"), [], paper=True)
            print(f"  📝 PAPER {sig['direction']} {sig['symbol']} score={sig['score']} "
                  f"sl={sig['sl_pct']*100:.2f}% tp={sig['tp_pct']*100:.2f}%")
            return
        self._write_active(sig["symbol"], sig["direction"])

        sweep = " 🎯 SWEEP" if sig.get("swept") else ""
        rr    = round(sig["tp_pct"] / sig["sl_pct"], 1) if sig["sl_pct"] > 0 else 2.0
        if sig.get("is_cascade_entry"):
            header = f"{BOT_NAME} 🚨 <b>CASCADE ENTRY {sig['direction']} — {sig['symbol']}</b>{sweep}"
            extra  = (f"\nCascade: {sig['cascade_n']} trades "
                      f"${sig['cascade_vol']:,.0f} | Fast-path entry\n")
        else:
            header = f"{BOT_NAME} <b>REVERSAL {sig['direction']} — {sig['symbol']}</b>{sweep}"
            extra  = "\n"

        tg(f"{header}\n{extra}"
           f"Entry  <b>${sig['entry']:.6g}</b>\n"
           f"🛑 SL   ${sig['sl']:.6g}  (-{sig['sl_pct']*100:.2f}%)\n"
           f"🎯 TP   ${sig['tp']:.6g}  (+{sig['tp_pct']*100:.2f}%)  R/R {rr}x\n\n"
           f"OB: {sig['ob_ratio']}x | Vol: {sig['vol_spike']}x | "
           f"Wick: {sig['wick']} | Score: {sig['score']}/10\n"
           f"BTC RSI: {sig['htf_rsi']:.0f} | Coin RSI: {sig['coin_rsi']:.0f} | "
           f"ML: {sig['ml_prob']*100:.0f}%")

        print(f"  🔥 {sig['direction']} {sig['symbol']} "
              f"OB={sig['ob_ratio']} score={sig['score']} "
              f"{'🚨LIQ' if sig.get('is_liq') else ''}")

        ex_symbol = sig["symbol"].replace("USDT", "/USDT")
        opened    = []
        for executor in self.executors:
            try:
                ok = executor.on_signal(Signal(
                    symbol    = ex_symbol,
                    direction = sig["direction"],
                    entry     = sig["entry"],
                    sl        = sig["sl"],
                    tp1       = sig["entry"] * (1 + sig["sl_pct"]) if sig["direction"] == "LONG"
                                else sig["entry"] * (1 - sig["sl_pct"]),
                    tp2       = sig["tp"],
                    tp3       = sig["tp"],
                    atr       = sig["atr"],
                    score     = sig["score"],
                    rr        = rr,
                    regime    = "REVERSAL",
                    reasons   = [
                        f"OB {sig['ob_ratio']}x",
                        f"BTC RSI {sig['htf_rsi']:.0f}",
                        f"Vol {sig['vol_spike']}x",
                        f"Wick {sig['wick']}",
                        ("SWEEP " + str(sig['sweep_level'])) if sig.get('swept') else "No sweep",
                        f"Score {sig['score']}",
                    ],
                ))
                if ok:
                    opened.append(executor)
            except Exception as e:
                print(f"  Executor [{executor.label}] err: {e}")
        self._record_signal(sig.get("_db_row"), ex_symbol, opened)

    def _record_signal(self, db_row: dict, ex_symbol: str, opened: list,
                       paper: bool = False):
        """
        Write a signal row only if it became a real trade (or, with no
        executors configured, as a paper signal). Rejected signals — max
        positions, same symbol open, opposite side open, funding — used to be
        logged too and then labelled from the ticker ~10 min later, which
        polluted the ML training set with trades that never happened.
        """
        if db_row is None:
            return
        if self.executors and not opened and not paper:
            print(f"  [DB] {ex_symbol} not executed on any account — not logged")
            return
        row = dict(db_row)
        row["executed"] = 1.0 if opened else 0.0
        if opened:
            t = opened[0].active_trades.get(ex_symbol)
            if t and t.entry_price > 0:
                row["entry"] = t.entry_price   # actual fill, not the scan price
        sig_id = log_signal(row)
        for ex in opened:
            t = ex.active_trades.get(ex_symbol)
            if t:
                t.signal_id = sig_id

    def _on_trade_closed(self, trade, result: dict):
        """Executor close callback — labels the signal from the realised,
        fee-inclusive result instead of a ticker read."""
        sig_id = getattr(trade, "signal_id", 0)
        if not sig_id:
            return
        net   = result.get("net_pnl_usd", 0.0)
        hold  = (time.time() - trade.open_time) / 60
        label = "WIN" if net > 0 else "LOSS"
        if update_outcome(sig_id, label, result.get("pnl_pct", 0.0), hold,
                          exit_price=result.get("exit"), r_mult=result.get("r_mult"),
                          net_pnl_usd=net):
            print(f"  [Outcome] {label} #{sig_id} {trade.symbol} "
                  f"{result.get('r_mult', 0):+.2f}R ${net:+.2f} ({result.get('source')})")

    def _attach_recovered_trades(self):
        """After a restart, re-link positions recovered from Bitget to their
        open signal rows so the close callback can label them."""
        try:
            conn = sqlite3.connect(DB_PATH)
            for ex in self.executors:
                for t in ex.active_trades.values():
                    if getattr(t, "signal_id", 0):
                        continue
                    row = conn.execute(
                        "SELECT id FROM signals WHERE outcome IS NULL AND executed=1 "
                        "AND symbol=? AND direction=? ORDER BY id DESC LIMIT 1",
                        (t.symbol.replace("/", ""), t.direction)).fetchone()
                    if row:
                        t.signal_id = row[0]
                        print(f"  [DB] Re-linked recovered {t.symbol} to signal #{row[0]}")
            conn.close()
        except Exception as e:
            print(f"  [DB] re-link error: {e}")

    # ── OUTCOME TRACKER ────────────────────────────────────────────
    def _track_outcomes(self):
        """
        Background thread. Polls every 60s, marks WIN/LOSS on completed signals.

        Executed trades are labelled by the executor's close callback
        (_on_trade_closed) from Bitget's realised result. This thread only:
        1. Resolves executed rows the callback missed (bot was down when the
           position closed) from Bitget position history; rows that can't be
           resolved after 72h are marked UNKNOWN and excluded from ML.
        2. Labels paper signals (no executors configured) by TP / SL / expiry
           at MAX_HOLD_M, net of estimated taker fees.
        """
        print("  [OutcomeTracker] started")
        _seen         = set()   # fully resolved — never re-check
        _open_on_ex   = set()   # symbols confirmed open on Bitget this loop
        while True:
            try:
                # Fetch all currently open positions from every account once per loop.
                # This is the ground truth — if a symbol isn't open on ANY account
                # it closed. A signal is only "closed" once it's gone from all of
                # them; if any single account's fetch fails, treat the whole cycle
                # as unreliable rather than risk a false close from a partial read.
                try:
                    if self.executors:
                        _open_on_ex   = set()
                        all_fetches_ok = True
                        for executor in self.executors:
                            try:
                                live_positions = executor.client.get_positions()
                            except Exception:
                                all_fetches_ok = False
                                continue
                            # Track as "symbol:direction" — direction-specific so LONG bot
                            # won't treat a SHORT bot's ETH position as its own open trade
                            for p in live_positions:
                                if float(p.get("total", 0)) > 0:
                                    sym_key = p.get("symbol","").replace("USDT","") + "USDT"
                                    side    = p.get("holdSide","").upper()
                                    dir_key = "LONG" if side == "LONG" else "SHORT"
                                    _open_on_ex.add(f"{sym_key}:{dir_key}")
                        self._last_pos_fetch_ok = all_fetches_ok
                    else:
                        _open_on_ex = set()
                        self._last_pos_fetch_ok = False
                except Exception as _ex_e:
                    _open_on_ex = set()
                    self._last_pos_fetch_ok = False  # fetch failed — skip position check

                conn      = sqlite3.connect(DB_PATH)
                open_sigs = conn.execute(
                    "SELECT id, symbol, direction, entry, sl, tp, ts, executed "
                    "FROM signals WHERE outcome IS NULL"
                ).fetchall()
                conn.close()

                tracked_ids = {getattr(t, "signal_id", 0)
                               for ex in self.executors
                               for t in list(ex.active_trades.values())}
                fetch_ok = getattr(self, "_last_pos_fetch_ok", False)

                for sig_id, symbol, direction, entry, sl, tp, ts_str, executed in open_sigs:
                    if sig_id in _seen: continue
                    try:
                        ts      = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                        age_min = (datetime.now(timezone.utc) - ts).total_seconds() / 60
                    except:
                        ts, age_min = None, 0

                    # ── Executed trades ───────────────────────────────────
                    # Normally labelled by the executor's close callback with
                    # Bitget's realised, fee-inclusive result. This is only a
                    # fallback for positions that closed while the bot was
                    # down or were never re-linked after a restart.
                    if executed == 1:
                        if (age_min < 15 or sig_id in tracked_ids or not fetch_ok
                                or f"{symbol}:{direction}" in _open_on_ex):
                            continue
                        opened_at = ts.timestamp() if ts else time.time() - 86400
                        result = None
                        for ex in self.executors:
                            result = ex.fetch_close_result(
                                symbol.replace("USDT", "/USDT"), direction, opened_at)
                            if result:
                                break
                        if result:
                            net = result["net_pnl_usd"]
                            update_outcome(sig_id, "WIN" if net > 0 else "LOSS",
                                           result["pnl_pct"], age_min,
                                           exit_price=result["exit"], net_pnl_usd=net)
                            print(f"  [Outcome] #{sig_id} {symbol} resolved from "
                                  f"position history: ${net:+.2f}")
                            _seen.add(sig_id)
                        elif age_min > 72 * 60:
                            # Can't find the close anywhere — keep it out of
                            # the ML set rather than guessing a label.
                            update_outcome(sig_id, "UNKNOWN", None, age_min)
                            _seen.add(sig_id)
                        continue

                    # ── Paper signals (no executors) and legacy rows ──────
                    if sl == 0 or tp == 0: continue
                    if age_min < 2:        continue

                    # Get current price
                    try:
                        tick  = _ex.fetch_ticker(_sym(symbol))
                        price = float(tick.get("last", entry) or entry)
                    except:
                        continue

                    hit_tp  = (direction == "LONG"  and price >= tp) or \
                              (direction == "SHORT" and price <= tp)
                    hit_sl  = (direction == "LONG"  and price <= sl) or \
                              (direction == "SHORT" and price >= sl)
                    expired = age_min >= MAX_HOLD_M
                    fees    = 2 * 0.0006   # taker in + out

                    if hit_tp:
                        pnl = abs(tp - entry) / entry - fees
                        update_outcome(sig_id, "WIN", pnl, age_min, exit_price=tp)
                        _seen.add(sig_id)
                        print(f"  [Outcome] ✅ WIN  {symbol} {pnl*100:+.2f}% in {age_min:.0f}m (TP hit, paper)")
                    elif hit_sl:
                        pnl = -abs(sl - entry) / entry - fees
                        update_outcome(sig_id, "LOSS", pnl, age_min, exit_price=sl)
                        _seen.add(sig_id)
                        print(f"  [Outcome] ❌ LOSS {symbol} {pnl*100:.2f}% in {age_min:.0f}m (SL hit, paper)")
                    elif expired:
                        pnl = ((price - entry) / entry if direction == "LONG"
                               else (entry - price) / entry) - fees
                        outcome = "WIN" if pnl > 0 else "LOSS"
                        update_outcome(sig_id, outcome, pnl, age_min, exit_price=price)
                        _seen.add(sig_id)
                        print(f"  [Outcome] ⏱ EXP  {symbol} {outcome} "
                              f"{pnl*100:+.2f}% after {age_min:.0f}m (paper)")

            except Exception as e:
                print(f"  [OutcomeTracker err] {e}")
            time.sleep(60)

    # ── DAILY SUMMARY ──────────────────────────────────────────────
    def _daily_summary(self):
        try:
            today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            conn  = sqlite3.connect(DB_PATH)
            row   = conn.execute(
                "SELECT COUNT(*), SUM(outcome='WIN'), SUM(outcome='LOSS'), AVG(pnl_pct) "
                "FROM signals WHERE ts LIKE ? AND outcome IS NOT NULL",
                (f"{today}%",)).fetchone()
            all_t = conn.execute(
                "SELECT COUNT(*), SUM(outcome='WIN'), SUM(pnl_pct) "
                "FROM signals WHERE outcome IS NOT NULL").fetchone()
            # Realised, fee-inclusive results per strategy (executed trades only)
            per_src = conn.execute(
                "SELECT source, executed, COUNT(*), SUM(outcome='WIN'), AVG(r_mult), "
                "SUM(net_pnl_usd), AVG(CASE WHEN sl>0 AND entry>0 "
                "THEN pnl_pct / (ABS(entry-sl)/entry) END) FROM signals "
                "WHERE outcome IN ('WIN','LOSS') AND source IS NOT NULL "
                "GROUP BY source, executed ORDER BY source").fetchall()
            conn.close()
            strat_lines = "".join(
                (f"\n{src}: {cnt} trades | {(wins or 0) / cnt * 100:.0f}% win | "
                 f"avg {(avg_r or 0):+.2f}R | ${(net or 0):+.2f}")
                if ex_ == 1 else
                (f"\n{src} (paper): {cnt} | {(wins or 0) / cnt * 100:.0f}% win | "
                 f"avg {(paper_r or 0):+.2f}R")
                for src, ex_, cnt, wins, avg_r, net, paper_r in per_src if cnt)
            if strat_lines:
                strat_lines = "\n\n<b>Realised by strategy</b>" + strat_lines

            n, w, l, avg = row[0] or 0, row[1] or 0, row[2] or 0, row[3] or 0
            at, aw, ap   = all_t[0] or 0, all_t[1] or 0, all_t[2] or 0
            ml_line     = f"{count_completed()}/{ML_MIN_SAMPLES}"
            regime_line = get_btc_regime()['regime']

            # Wallet balance is account-specific — send one summary per account
            # to its own paired Telegram chat, sharing the strategy-level stats.
            for executor in self.executors:
                bal = "?"
                try:
                    bal = f"${executor.client.get_balance():.2f}"
                except: pass
                executor.tg(
                    f"{BOT_NAME} · {executor.label} <b>Daily Summary — {today}</b>\n\n"
                    f"💰 Wallet: <b>{bal} USDT</b>\n\n"
                    f"Today: {n} trades | {w}W/{l}L | avg {(avg or 0)*100:+.2f}%\n"
                    f"All time: {at} trades | {aw}W | total {(ap or 0)*100:+.2f}%"
                    f"{strat_lines}\n\n"
                    f"ML: {ml_line} | Regime: {regime_line}")
        except Exception as e:
            print(f"  [Summary err] {e}")

    # ── MAIN LOOP ──────────────────────────────────────────────────
    def run(self):
        print(f"\n{'='*60}")
        print(f"  ORDERFLOW REVERSAL SCANNER v3.0 [{MODE} BOT]")
        print(f"  Coins: {len(COINS)} | OB: {OB_IMBALANCE_MIN}x | "
              f"LT: ${LARGE_TRADE_USD:,}x{LARGE_TRADE_COUNT}")
        print(f"  HTF RSI: >{HTF_RSI_OB:.0f} SHORT / <{HTF_RSI_OS:.0f} LONG | "
              f"Extension: >{HTF_EXTENSION_PCT*100:.1f}%")
        print(f"  SL: {SL_PCT_MIN*100:.1f}–{SL_PCT_MAX*100:.1f}% ATR-adaptive | "
              f"TP: ≥2:1 R/R")
        print(f"  DB: {DB_PATH}")
        print(f"{'='*60}\n")

        if os.path.realpath(_DATA_DIR).startswith("/tmp"):
            msg = (f"⚠️ <b>Signal DB is on ephemeral storage</b> ({DB_PATH})\n"
                   f"Trade history and ML progress are wiped on every redeploy. "
                   f"Mount a Railway volume at /app/data (or set DATA_DIR).")
            print("  " + msg.replace("<b>", "").replace("</b>", ""))
            tg(msg)

        print("  Testing connectivity...")
        try:
            ob = get_ob("BTCUSDT")
            print(f"  ✅ OB: BTC={ob:.3f}")
        except Exception as e:
            print(f"  ⚠️  OB failed: {e}")
        try:
            htf = get_htf_bias()
            print(f"  ✅ HTF: {htf['bias']} RSI={htf['rsi']:.0f} dist={htf['dist_pct']*100:+.2f}%")
        except Exception as e:
            print(f"  ⚠️  HTF failed: {e}")
        try:
            _refresh_news_cache()
            print(f"  ✅ News: {len(_news_cache['events'])} events loaded")
        except Exception as e:
            print(f"  ⚠️  News failed: {e}")
        print("  Connectivity test done\n")

        threading.Thread(target=self._track_outcomes, daemon=True).start()
        threading.Thread(target=_scan_liquidations_loop, daemon=True).start()
        if QUANT_ENABLED:
            threading.Thread(target=self._quant_scan_loop, daemon=True).start()
        if TREND_ENABLED:
            threading.Thread(target=self._trend_scan_loop, daemon=True).start()

        htf  = get_htf_bias()
        ml_n = count_completed()
        if (_long_model or _short_model) and ml_n >= ML_MIN_SAMPLES:
            ml_status = f"✅ Active ({ml_n} trades)"
        else:
            ml_status = f"⏳ Warming ({ml_n}/{ML_MIN_SAMPLES})"
        gate_chain = (f"Trend: {'✅ ' + TREND_DIRECTIONS if TREND_ENABLED else '⛔ OFF'} | "
                      f"Reversal: {REVERSAL_MODE.upper()} | "
                      f"Quant: {'ON' if QUANT_ENABLED else 'OFF'}")
        cascade_status = ("✅ ON" if CASCADE_ENABLED else "⛔ OFF") + f" ({REVERSAL_MODE})"

        # Wallet balance is account-specific — one "Live" message per account
        # to its own paired Telegram chat.
        for executor in self.executors:
            bal = "unknown"
            try:
                b = executor.client.get_balance()
                if b: bal = f"${b:.2f} USDT"
            except: pass
            executor.tg(
                f"{BOT_NAME} · {executor.label} <b>Live</b>\n\n"
                f"💰 Wallet: <b>{bal}</b>\n"
                f"HTF: {htf['bias']} | RSI: {htf['rsi']:.0f} | "
                f"Ext: {htf['dist_pct']*100:+.2f}%\n"
                f"ML: {ml_status} | Cascade: {cascade_status}\n"
                f"Strategies: {gate_chain}")

        while True:
            try:
                self.cycle += 1
                now = datetime.now(timezone.utc)

                # Midnight summary
                if now.hour == 0 and now.minute == 0:
                    if time.time() - self.last_summary > 3600:
                        self.last_summary = time.time()
                        threading.Thread(target=self._daily_summary, daemon=True).start()

                # ML retrain
                if time.time() - self.last_train > ML_RETRAIN_EVERY:
                    if count_completed() >= ML_MIN_SAMPLES:
                        self.last_train = time.time()
                        threading.Thread(target=retrain_ml,
                                        args=(DB_PATH, MODELS_DIR, MODE),
                                        daemon=True).start()

                # Scan all coins — two paths run per symbol:
                # 1. Normal reversal path (check) — all 8 gates
                # 2. Cascade fast-path (check_cascade) — 3 gates, fires on liq events
                # Both paths share cooldown — a cascade entry blocks normal entry
                # on the same symbol for the cascade cooldown period.
                found = 0
                for sym in (COINS if REVERSAL_MODE != "off" else []):
                    # ── Cascade fast-path (checked first — highest priority) ──
                    if CASCADE_ENABLED and not self._cool(sym):
                        cascade_sig = self.check_cascade(sym)
                        if cascade_sig:
                            self._fire(cascade_sig)
                            # Set both cooldowns so normal path doesn't re-enter
                            self.cooldowns[sym]         = time.time()
                            self._set_cascade_cooldown(sym)
                            found += 1
                            time.sleep(0.4)
                            continue  # skip normal check this cycle

                    # ── Normal reversal path ─────────────────────────────────
                    if self._cool(sym):
                        time.sleep(0.1)
                        continue
                    sig = self.check(sym)
                    if sig:
                        self._fire(sig)
                        found += 1
                    time.sleep(0.4)

                if self.cycle % 10 == 0:
                    ml_n = count_completed()
                    ml_s = (f"Active ({ml_n})"
                            if (_long_model and ml_n >= ML_MIN_SAMPLES)
                            else f"Warming ({ml_n}/{ML_MIN_SAMPLES})")
                    htf  = get_htf_bias()
                    casc = "⚡ON" if CASCADE_ENABLED else "⛔OFF"
                    print(f"[Cycle #{self.cycle}] Signals: {found} | "
                          f"ML: {ml_s} | Cascade: {casc} | "
                          f"HTF: {htf['bias']} RSI:{htf['rsi']:.0f}")

                time.sleep(10)

            except KeyboardInterrupt:
                print("\nStopped.")
                tg("🛑 Reversal bot stopped.")
                break
            except Exception as e:
                import traceback
                print(f"[ERROR] {e}\n{traceback.format_exc()}")
                time.sleep(15)


# ══════════════════════════════════════════════════════════════════════
#  QUANT SCANNER — continuation / trend-following strategy
#  Runs as a background thread inside Scanner.
#  Uses Bitget public OHLCV (Binance geo-blocks Railway egress IPs).
#  Fires signals through the same executor as the reversal bot.
#
#  Strategy: multi-timeframe indicator confluence (EMA, RSI, MACD,
#  Stoch, BB, ADX, OBV, squeeze) + SMC (FVG, sweep, OB) + HTF bias.
#  Complementary to the reversal bot — catches trending continuation
#  moves while the reversal bot catches exhaustion/reversal entries.
# ══════════════════════════════════════════════════════════════════════
try:
    import pandas as pd
    _QUANT_DEPS = True
except ImportError:
    _QUANT_DEPS = False
    print(" [QUANT] pandas not installed — quant scanner disabled")

# ── Pure numpy/pandas indicator implementations ───────────────────
# No pandas_ta dependency — runs on Python 3.11 with standard packages
import numpy as _np

def _ema(s: "pd.Series", n: int) -> "pd.Series":
    return s.ewm(span=n, adjust=False).mean()

def _sma(s: "pd.Series", n: int) -> "pd.Series":
    return s.rolling(n).mean()

def _rsi(c: "pd.Series", n: int = 14) -> "pd.Series":
    delta = c.diff()
    gain  = delta.clip(lower=0).ewm(com=n-1, adjust=False).mean()
    loss  = (-delta.clip(upper=0)).ewm(com=n-1, adjust=False).mean()
    rs    = gain / loss.replace(0, _np.nan)
    return 100 - (100 / (1 + rs))

def _atr(h: "pd.Series", l: "pd.Series", c: "pd.Series", n: int = 14) -> "pd.Series":
    tr = _np.maximum(h - l,
         _np.maximum(_np.abs(h - c.shift(1)),
                     _np.abs(l - c.shift(1))))
    return pd.Series(tr, index=c.index).ewm(com=n-1, adjust=False).mean()

def _macd(c: "pd.Series", fast=12, slow=26, sig=9):
    """Returns (macd_line, signal_line, histogram)"""
    m = _ema(c, fast) - _ema(c, slow)
    s = _ema(m, sig)
    return m, s, m - s

def _stochrsi(c: "pd.Series", n: int = 14, k: int = 3) -> "pd.Series":
    rsi  = _rsi(c, n)
    rsi_min = rsi.rolling(n).min()
    rsi_max = rsi.rolling(n).max()
    rng = (rsi_max - rsi_min).replace(0, _np.nan)
    stoch = (rsi - rsi_min) / rng * 100
    return stoch.rolling(k).mean()  # smoothed %K

def _bbands(c: "pd.Series", n: int = 20, std: float = 2.0):
    """Returns (upper, lower, pct_b)"""
    mid   = _sma(c, n)
    sigma = c.rolling(n).std()
    upper = mid + std * sigma
    lower = mid - std * sigma
    pct_b = (c - lower) / (upper - lower).replace(0, _np.nan)
    return upper, lower, pct_b

def _obv(c: "pd.Series", v: "pd.Series") -> "pd.Series":
    sign = _np.sign(c.diff()).fillna(0)
    return (sign * v).cumsum()

def _adx(h: "pd.Series", l: "pd.Series", c: "pd.Series", n: int = 14):
    """Returns (adx, +DI, -DI)"""
    up   = h.diff()
    down = -l.diff()
    plus_dm  = _np.where((up > down) & (up > 0), up, 0.0)
    minus_dm = _np.where((down > up) & (down > 0), down, 0.0)
    atr_s    = _atr(h, l, c, n)
    plus_di  = 100 * pd.Series(plus_dm,  index=c.index).ewm(com=n-1, adjust=False).mean() / atr_s
    minus_di = 100 * pd.Series(minus_dm, index=c.index).ewm(com=n-1, adjust=False).mean() / atr_s
    dx       = 100 * _np.abs(plus_di - minus_di) / (plus_di + minus_di).replace(0, _np.nan)
    adx_val  = dx.ewm(com=n-1, adjust=False).mean()
    return adx_val, plus_di, minus_di

def _keltner(h: "pd.Series", l: "pd.Series", c: "pd.Series",
             n: int = 20, scalar: float = 1.5):
    """Returns (upper, lower) Keltner Channel bands."""
    mid   = _ema(c, n)
    atr_s = _atr(h, l, c, n)
    return mid + scalar * atr_s, mid - scalar * atr_s

# Bitget exchange for quant scanner (public OHLCV, no keys needed).
# Binance geo-blocks Railway's egress IPs (HTTP 451), so this reuses the
# same exchange the main reversal gates already fetch OHLCV from.
try:
    _qex = ccxt.bitget({
        "enableRateLimit": True,
        "options": {"defaultType": "swap"},
        "timeout": 30_000,
    })
    _qex_lock = threading.Lock()
    _qex_available = True
except Exception:
    _qex_available = False

_q_ohlcv_cache: dict = {}
_Q_HTF_TTL = {"4h": 240, "1d": 1800}


def _q_fetch(symbol: str, tf: str, limit: int):
    """Thread-safe OHLCV fetch for quant scanner with HTF caching."""
    ttl = _Q_HTF_TTL.get(tf, 0)
    key = (symbol, tf)
    if ttl > 0:
        cached = _q_ohlcv_cache.get(key)
        if cached and (time.time() - cached[1]) < ttl:
            return cached[0]
    try:
        bg_symbol = symbol if symbol.endswith(":USDT") else symbol + ":USDT"
        with _qex_lock:
            raw = _qex.fetch_ohlcv(bg_symbol, tf, limit=limit)
        if len(raw) < 50:
            return None
        df = pd.DataFrame(raw, columns=["ts","Open","High","Low","Close","Vol"])
        df["ts"] = pd.to_datetime(df["ts"], unit="ms")
        df.set_index("ts", inplace=True)
        df = df.astype(float)
        if ttl > 0:
            _q_ohlcv_cache[key] = (df, time.time())
        return df
    except Exception as e:
        print(f" [QUANT] fetch {symbol} {tf}: {e}")
        return None


def _q_enrich(df: pd.DataFrame) -> pd.DataFrame:
    """Add all technical indicators needed for quant scoring."""
    df = df.copy()
    c, h, l, v = df["Close"], df["High"], df["Low"], df["Vol"]

    df["ema20"]  = _ema(c, 20)
    df["ema50"]  = _ema(c, 50)
    df["ema200"] = _ema(c, 200)
    df["rsi"]    = _rsi(c, 14)
    df["atr"]    = _atr(h, l, c, 14)

    macd_line, macd_sig, macd_hist = _macd(c, 12, 26, 9)
    df["macd"]   = macd_line
    df["macd_s"] = macd_sig
    df["macd_h"] = macd_hist

    df["stoch_k"] = _stochrsi(c, 14)

    bb_up, bb_lo, bb_pct = _bbands(c, 20, 2.0)
    df["bb_up"]  = bb_up
    df["bb_lo"]  = bb_lo
    df["bb_pct"] = bb_pct

    df["vol_ma20"]  = _sma(v, 20)
    df["vol_ratio"] = v / df["vol_ma20"].replace(0, float("nan"))

    obv_s = _obv(c, v)
    df["obv"]     = obv_s
    df["obv_ema"] = _ema(obv_s, 20)

    adx_val, plus_di, minus_di = _adx(h, l, c, 14)
    df["adx"] = adx_val
    df["dmp"] = plus_di
    df["dmn"] = minus_di

    # TTM squeeze proxy: BB inside Keltner = squeeze ON
    kc_up, kc_lo = _keltner(h, l, c, 20, 1.5)
    df["sq_on"]  = (bb_up < kc_up) & (bb_lo > kc_lo)
    df["sq_off"] = ~df["sq_on"]

    # Engulfing candles
    o = df["Open"]
    df["bear_engulf"] = (o.shift(1) < c.shift(1)) & (o > c) & \
                        (o > c.shift(1)) & (c < o.shift(1))
    df["bull_engulf"] = (o.shift(1) > c.shift(1)) & (o < c) & \
                        (o < c.shift(1)) & (c > o.shift(1))
    return df


def _q_fractal_highs(df, n=2):
    data = df["High"].values[-100:]
    out = []
    for i in range(n, len(data) - n):
        if all(data[i] > data[i-j] for j in range(1, n+1)) \
                and all(data[i] > data[i+j] for j in range(1, n+1)):
            out.append(float(data[i]))
    return sorted(set(out))


def _q_fractal_lows(df, n=2):
    data = df["Low"].values[-100:]
    out = []
    for i in range(n, len(data) - n):
        if all(data[i] < data[i-j] for j in range(1, n+1)) \
                and all(data[i] < data[i+j] for j in range(1, n+1)):
            out.append(float(data[i]))
    return sorted(set(out))


def _q_liq_sweep(df, lookback=15):
    """Detect liquidity sweep on last candle."""
    if len(df) < lookback + 2:
        return None
    recent     = df.iloc[-(lookback + 1):-1]
    last       = df.iloc[-1]
    swing_high = float(recent["High"].max())
    swing_low  = float(recent["Low"].min())
    hi, lo, cl = float(last["High"]), float(last["Low"]), float(last["Close"])
    if hi > swing_high and cl < swing_high and (hi - swing_high) / swing_high * 100 > 0.05:
        return {"type": "BEAR_SWEEP", "wick_pct": round((hi - swing_high) / swing_high * 100, 3)}
    if lo < swing_low  and cl > swing_low  and (swing_low - lo)  / swing_low  * 100 > 0.05:
        return {"type": "BULL_SWEEP", "wick_pct": round((swing_low - lo) / swing_low * 100, 3)}
    return None


# Global HTF bias cache for quant scanner (re-uses BTC 4h from Bitget)
_q_htf_cache: dict = {"bias": "NEUTRAL", "ts": 0.0}
_Q_HTF_BIAS_TTL = 14400  # 4h


def _q_get_htf_bias() -> str:
    """
    BTC 4h swing structure. Returns 'LONG', 'SHORT', or 'NEUTRAL'.
    Re-checks every 4h. Quant scanner only takes trades WITH this bias.
    """
    global _q_htf_cache
    if time.time() - _q_htf_cache["ts"] < _Q_HTF_BIAS_TTL:
        return _q_htf_cache["bias"]
    try:
        df = _q_fetch("BTC/USDT", "4h", 60)
        if df is None or len(df) < 30:
            return "NEUTRAL"
        highs = df["High"].values
        lows  = df["Low"].values
        swing_highs, swing_lows = [], []
        for i in range(3, len(highs) - 1):
            if highs[i] > highs[i-1] and highs[i] > highs[i-2] and highs[i] > highs[i+1]:
                swing_highs.append(float(highs[i]))
            if lows[i] < lows[i-1] and lows[i] < lows[i-2] and lows[i] < lows[i+1]:
                swing_lows.append(float(lows[i]))
        if len(swing_highs) < 2 or len(swing_lows) < 2:
            return "NEUTRAL"
        sh = swing_highs[-3:] if len(swing_highs) >= 3 else swing_highs
        sl = swing_lows[-3:]  if len(swing_lows)  >= 3 else swing_lows
        hh = all(sh[i] > sh[i-1] for i in range(1, len(sh)))
        hl = all(sl[i] > sl[i-1] for i in range(1, len(sl)))
        lh = all(sh[i] < sh[i-1] for i in range(1, len(sh)))
        ll = all(sl[i] < sl[i-1] for i in range(1, len(sl)))
        if hh and hl:   bias = "LONG"
        elif lh and ll: bias = "SHORT"
        elif hh or hl:  bias = "LONG"
        elif lh or ll:  bias = "SHORT"
        else:           bias = "NEUTRAL"
        _q_htf_cache = {"bias": bias, "ts": time.time()}
        print(f" [QUANT] HTF bias: {bias}")
        return bias
    except Exception as e:
        print(f" [QUANT] HTF bias error: {e}")
        return "NEUTRAL"


def _q_score(sym_binance: str, df1h: pd.DataFrame, df4h: pd.DataFrame,
             df1d: pd.DataFrame, live_price: float = None) -> dict | None:
    """
    Score a symbol using multi-timeframe confluence.
    Returns signal dict compatible with _fire_quant(), or None.

    Scoring gates:
      Trend (EMA200 1h+4h, EMA50 daily)  → establishes direction
      Momentum (RSI, MACD, StochRSI)     → confirms move
      Volume (OBV, vol spike)             → real money behind move
      Structure (ADX, BB, squeeze)        → trend quality
      SMC (sweep bonus)                   → entry timing

    MIN_SCORE for quant signals = 6.5 (same threshold as reversal bot).

    The dataframes must contain CLOSED candles only (the caller drops the
    forming bar). live_price is the current price used for entry/SL/TP.
    """
    _f = lambda v, d=0.0: d if v is None or (isinstance(v, float) and v != v) else float(v)
    _b = lambda v: bool(v) if v is not None else False

    r1 = df1h.iloc[-1]
    r4 = df4h.iloc[-1]
    rd = df1d.iloc[-1]

    price = _f(live_price) if live_price else _f(r1["Close"])
    if price <= 0:
        return None

    long_pts = 0.0; short_pts = 0.0
    long_conf = 0;  short_conf = 0
    reasons_l = []; reasons_s = []

    # ── Trend gates (max ~4.5 pts) ──────────────────────────────
    ema200_1h = _f(r1.get("ema200")); ema200_4h = _f(r4.get("ema200"))
    ema50_1d  = _f(rd.get("ema50"));  ema20_1h  = _f(r1.get("ema20"))
    ema50_1h  = _f(r1.get("ema50"))

    if ema200_1h > 0:
        if price > ema200_1h: long_pts += 0.8;  reasons_l.append("Price > EMA200(1h)")
        else:                  short_pts += 0.8;  reasons_s.append("Price < EMA200(1h)")
    if ema200_4h > 0:
        if price > ema200_4h: long_pts += 1.4;  reasons_l.append("Price > EMA200(4h)")
        else:                  short_pts += 1.4;  reasons_s.append("Price < EMA200(4h)")
    if ema50_1d > 0:
        if price > ema50_1d:  long_pts += 1.6;  reasons_l.append("Price > EMA50(Daily)")
        else:                  short_pts += 1.6;  reasons_s.append("Price < EMA50(Daily)")
    if ema20_1h > 0 and ema50_1h > 0:
        if ema20_1h > ema50_1h: long_pts += 0.5; reasons_l.append("EMA20 > EMA50(1h)")
        else:                    short_pts += 0.5; reasons_s.append("EMA20 < EMA50(1h)")

    # ── Momentum / Confirmation gates ──────────────────────────
    rsi1h = _f(r1.get("rsi"), 50.0); rsi4h = _f(r4.get("rsi"), 50.0)
    if rsi1h > 50 and rsi4h > 50:
        long_pts += 0.8;  long_conf += 1;  reasons_l.append(f"RSI bullish {rsi1h:.0f}")
    elif rsi1h < 50 and rsi4h < 50:
        short_pts += 0.8; short_conf += 1; reasons_s.append(f"RSI bearish {rsi1h:.0f}")
    if rsi1h < 38:
        long_pts += 0.5;  long_conf += 1;  reasons_l.append(f"RSI oversold {rsi1h:.0f}")
    elif rsi1h > 62:
        short_pts += 0.5; short_conf += 1; reasons_s.append(f"RSI overbought {rsi1h:.0f}")

    mh1 = _f(r1.get("macd_h")); mc1 = _f(r1.get("macd")); ms1 = _f(r1.get("macd_s"))
    mh4 = _f(r4.get("macd_h"))
    if mh1 > 0 and mc1 > ms1:
        long_pts += 0.7;  long_conf += 1;  reasons_l.append("MACD crossover bullish")
    elif mh1 < 0 and mc1 < ms1:
        short_pts += 0.7; short_conf += 1; reasons_s.append("MACD crossover bearish")
    if mh4 > 0:
        long_pts += 0.4;  long_conf += 1;  reasons_l.append("MACD hist+(4h)")
    elif mh4 < 0:
        short_pts += 0.4; short_conf += 1; reasons_s.append("MACD hist-(4h)")

    sk = _f(r1.get("stoch_k"), 50.0)
    if 20 < sk < 80:
        # rising stoch = bullish, falling = bearish (compare to prev)
        sk_prev = _f(df1h.iloc[-2].get("stoch_k"), 50.0) if len(df1h) > 1 else 50.0
        if sk > sk_prev:
            long_pts += 0.6;  long_conf += 1;  reasons_l.append(f"StochRSI rising {sk:.0f}")
        else:
            short_pts += 0.6; short_conf += 1; reasons_s.append(f"StochRSI falling {sk:.0f}")

    # ── Volume / OBV ────────────────────────────────────────────
    vr = _f(r1.get("vol_ratio"), 1.0)
    if vr > 1.4:
        long_pts += 0.4;  short_pts += 0.4
        long_conf += 1;   short_conf += 1
        reasons_l.append(f"Vol spike {vr:.1f}x"); reasons_s.append(f"Vol spike {vr:.1f}x")

    obv_v = _f(r1.get("obv")); obv_e = _f(r1.get("obv_ema"))
    if obv_e != 0:
        if obv_v > obv_e:
            long_pts += 0.7;  long_conf += 1;  reasons_l.append("OBV trending up")
        else:
            short_pts += 0.7; short_conf += 1; reasons_s.append("OBV trending down")

    # ── ADX / BB / Squeeze ──────────────────────────────────────
    adx_v = _f(r1.get("adx")); dmp = _f(r1.get("dmp")); dmn = _f(r1.get("dmn"))
    if adx_v > 20:
        if dmp > dmn:
            long_pts += 0.6;  long_conf += 1;  reasons_l.append(f"ADX {adx_v:.0f} +DI dominant")
        else:
            short_pts += 0.6; short_conf += 1; reasons_s.append(f"ADX {adx_v:.0f} -DI dominant")

    bb_pct = _f(r1.get("bb_pct"), 0.5)
    if bb_pct < 0.2:
        long_pts += 0.6;  long_conf += 1;  reasons_l.append(f"BB oversold {bb_pct:.2f}")
    elif bb_pct > 0.8:
        short_pts += 0.6; short_conf += 1; reasons_s.append(f"BB overbought {bb_pct:.2f}")

    sq_prev = _b(df1h.iloc[-2].get("sq_on")) if len(df1h) > 1 else False
    sq_now  = _b(r1.get("sq_off"))
    if sq_now and sq_prev:  # squeeze just released
        if mh1 > 0:
            long_pts += 1.2;  long_conf += 1;  reasons_l.append("Squeeze released LONG")
        else:
            short_pts += 1.2; short_conf += 1; reasons_s.append("Squeeze released SHORT")

    if _b(r1.get("bull_engulf")):
        long_pts += 0.5;  long_conf += 1;  reasons_l.append("Bull engulfing")
    if _b(r1.get("bear_engulf")):
        short_pts += 0.5; short_conf += 1; reasons_s.append("Bear engulfing")

    # ── Direction decision ───────────────────────────────────────
    if long_pts >= short_pts:
        direction = "LONG"; raw = long_pts; confirms = long_conf; reasons = reasons_l
    else:
        direction = "SHORT"; raw = short_pts; confirms = short_conf; reasons = reasons_s

    # Need at least 2 confirmation indicators
    if confirms < 2:
        return None

    # Normalise to 0–10
    TRUE_MAX = 11.9
    score = round(min(raw / TRUE_MAX * 10, 10.0), 2)
    if score < 6.5:
        return None

    # ── HTF bias filter — only trade WITH the structure ─────────
    htf_bias = _q_get_htf_bias()
    # LONG bot: take LONG signals only (bias must be LONG or NEUTRAL)
    # SHORT bot: take SHORT signals only (bias must be SHORT)
    if MODE == "LONG"  and direction != "LONG":  return None
    if MODE == "SHORT" and direction != "SHORT": return None
    if htf_bias == "SHORT" and direction == "LONG":  return None
    if htf_bias == "LONG"  and direction == "SHORT": return None
    if htf_bias == "NEUTRAL" and direction == "SHORT": return None

    # ── Momentum filter: price must be moving our way ────────────
    if len(df1h) >= 3:
        c1 = float(df1h["Close"].iloc[-1])
        c2 = float(df1h["Close"].iloc[-2])
        c3 = float(df1h["Close"].iloc[-3])
        if direction == "LONG"  and not (c1 > c2 or c2 > c3): return None
        if direction == "SHORT" and not (c1 < c2 or c2 < c3): return None

    # ── SMC sweep bonus ─────────────────────────────────────────
    sweep = _q_liq_sweep(df1h, lookback=15)
    sweep_bonus = 0.0
    sweep_desc  = ""
    if sweep:
        if direction == "LONG"  and sweep["type"] == "BULL_SWEEP":
            sweep_bonus = 1.2; sweep_desc = f"⚡ Liq sweep LONG ({sweep['wick_pct']}%)"
        elif direction == "SHORT" and sweep["type"] == "BEAR_SWEEP":
            sweep_bonus = 1.2; sweep_desc = f"⚡ Liq sweep SHORT ({sweep['wick_pct']}%)"
    score = round(min(score + sweep_bonus, 10.0), 2)
    if sweep_desc:
        reasons.insert(0, sweep_desc)

    # ── ATR-based levels ────────────────────────────────────────
    atr = _f(r1.get("atr"))
    if atr <= 0:
        atr = price * 0.012

    # SL = 1.5 ATR, capped at 2% from entry (MAX_SL_PCT is a cap, not a floor).
    # TP1 = 1R (was 1 ATR = 0.67R, which paid less on the half closed at TP1
    # than a full stop-out costs).
    SL_M  = 1.5; TP2_M = 3.5; TP3_M = 5.0
    MAX_SL_PCT = 0.02

    if direction == "LONG":
        sl   = round(max(price - atr * SL_M,  price * (1 - MAX_SL_PCT)), 8)
        risk = abs(price - sl)
        tp1  = round(price + risk, 8)
        tp2  = round(price + atr * TP2_M, 8)
        tp3  = round(price + atr * TP3_M, 8)
    else:
        sl   = round(min(price + atr * SL_M,  price * (1 + MAX_SL_PCT)), 8)
        risk = abs(price - sl)
        tp1  = round(price - risk, 8)
        tp2  = round(price - atr * TP2_M, 8)
        tp3  = round(price - atr * TP3_M, 8)

    # ── Structure-anchored TP2 (fractal swing) ──────────────────
    swing_highs = _q_fractal_highs(df1h, n=2)
    swing_lows  = _q_fractal_lows(df1h,  n=2)
    if direction == "LONG" and swing_highs:
        for sh in sorted([h for h in swing_highs if h > price * 1.003]):
            if risk > 0 and (sh - price) / risk >= 1.5:
                tp2 = round(sh, 8); tp3 = round(sh * 1.015, 8)
                reasons.append("🎯 TP = fractal resistance"); break
    elif direction == "SHORT" and swing_lows:
        for sl_sw in sorted([l for l in swing_lows if l < price * 0.997], reverse=True):
            if risk > 0 and (price - sl_sw) / risk >= 1.5:
                tp2 = round(sl_sw, 8); tp3 = round(sl_sw * 0.985, 8)
                reasons.append("🎯 TP = fractal support"); break

    rr = round(abs(tp2 - price) / risk, 2) if risk > 0 else 0
    if rr < 2.0:
        return None

    # Build symbol names
    # sym_binance arrives as ccxt format "BTC/USDT"
    # sym_display: strip slash → "BTCUSDT" (matches COINS list, used for cooldown key)
    # bitget_sym:  keep slash → "BTC/USDT" (executor expects this format)
    sym_display = sym_binance.replace("/", "")           # "BTCUSDT"
    bitget_sym  = sym_binance                            # "BTC/USDT" — already correct

    return {
        "source":    "QUANT",          # tag so Telegram shows it differently
        "symbol":    sym_display,
        "ex_symbol": bitget_sym,
        "direction": direction,
        "entry":     price,
        "sl":        sl,
        "tp1":       tp1,
        "tp2":       tp2,
        "tp3":       tp3,
        "atr":       round(atr, 8),
        "score":     score,
        "rr":        rr,
        "sl_pct":    abs(price - sl) / price,
        "tp_pct":    abs(tp2 - price) / price,
        "reasons":   reasons[:5],
        "rsi":       round(rsi1h, 1),
        "adx":       round(adx_v, 1),
        "vol_ratio": round(vr, 2),
        "htf_bias":  htf_bias,
        "has_sweep": bool(sweep_bonus > 0),
    }


# Quant scanner coin list: same 20 coins as reversal bot
# using Binance symbol format (no slash) for OHLCV fetching
_QUANT_COINS = [c.replace("USDT", "/USDT") for c in COINS]
_TREND_COINS = [c.replace("USDT", "/USDT") for c in TREND_COINS]
_QUANT_COOLDOWNS: dict = {}   # sym -> last_fired timestamp
_QUANT_COOLDOWN_S = 14400     # 4h per coin — continuation signals are slower


# ─────────────────────────────────────────────────────────────────────
#  Scanner class additions — methods added after class definition
# ─────────────────────────────────────────────────────────────────────
def _fire_quant(self, sig: dict):
    """
    Send a quant (continuation) signal to Telegram and executor.
    Mirrors _fire() but with a TREND label so you know which strategy fired.
    """
    _QUANT_COOLDOWNS[sig["symbol"]] = time.time()

    rr      = sig["rr"]
    sl_pct  = sig["sl_pct"] * 100
    tp_pct  = sig["tp_pct"] * 100
    reasons = " · ".join(sig["reasons"][:4])
    sweep_tag = " 🎯 SWEEP" if sig["has_sweep"] else ""
    score_tag = f"score={sig['score']}/10"

    tg(
        f"{BOT_NAME} 📈 <b>TREND {sig['direction']} — {sig['symbol']}</b>{sweep_tag}\n\n"
        f"Entry  <b>${sig['entry']:.6g}</b>\n"
        f"🛑 SL   ${sig['sl']:.6g}  (-{sl_pct:.2f}%)\n"
        f"🎯 TP   ${sig['tp2']:.6g}  (+{tp_pct:.2f}%)  R/R {rr}x\n\n"
        f"HTF: {sig['htf_bias']} | RSI: {sig['rsi']:.0f} | "
        f"ADX: {sig['adx']:.0f} | {score_tag}\n"
        f"<i>{reasons}</i>"
    )

    print(f"  📈 QUANT {sig['direction']} {sig['symbol']} "
          f"score={sig['score']} rr={rr}x{'  SWEEP' if sig['has_sweep'] else ''}")

    opened = []
    for executor in self.executors:
        try:
            ok = executor.on_signal(Signal(
                symbol    = sig["ex_symbol"],
                direction = sig["direction"],
                entry     = sig["entry"],
                sl        = sig["sl"],
                tp1       = sig["tp1"],
                tp2       = sig["tp2"],
                tp3       = sig["tp3"],
                atr       = sig["atr"],
                score     = sig["score"],
                rr        = sig["rr"],
                regime    = "TRENDING",
                reasons   = sig["reasons"],
            ))
            if ok:
                opened.append(executor)
        except Exception as e:
            print(f"  [QUANT] Executor [{executor.label}] error: {e}")

    # Quant trades were never recorded, so their results couldn't be measured.
    # Logged with source=QUANT (excluded from the reversal ML set).
    self._record_signal({
        "ts": datetime.now(timezone.utc).isoformat(),
        "symbol": sig["symbol"], "direction": sig["direction"],
        "entry": sig["entry"], "sl": sig["sl"], "tp": sig["tp2"],
        "atr": round(sig["atr"], 6), "score": round(sig["score"], 2),
        "ml_prob": None, "outcome": None, "pnl_pct": None, "hold_min": None,
        "source": "QUANT",
    }, sig["ex_symbol"], opened)


def _quant_scan_loop(self):
    """
    Background thread — scans all 20 coins every 5 minutes using the
    quant (continuation) strategy. Completely independent of the reversal
    bot's main loop. Both strategies share the same executors (one per
    configured account) and position limits — each executor's on_signal()
    enforces its own 5-position hard cap.
    """
    if not _QUANT_DEPS or not _qex_available:
        print(" [QUANT] Dependencies missing — quant scan disabled")
        return

    print(" [QUANT] Quant scanner thread started")
    tg(f"{BOT_NAME} 📡 Quant continuation scanner active\n"
       f"Strategy: EMA+RSI+MACD+OBV+ADX+SMC sweep\n"
       f"Cooldown: 4h/coin | Min score: 6.5 | R/R: ≥2.0")

    while True:
        try:
            found = 0
            htf_bias = _q_get_htf_bias()

            # Skip entirely if bias conflicts with this bot's direction
            if MODE == "LONG"  and htf_bias == "SHORT":
                print(f" [QUANT] HTF SHORT bias — LONG bot skipping scan")
                time.sleep(300)
                continue
            if MODE == "SHORT" and htf_bias in ("LONG", "NEUTRAL"):
                print(f" [QUANT] HTF {htf_bias} bias — SHORT bot skipping scan")
                time.sleep(300)
                continue

            for sym in _QUANT_COINS:
                # Per-coin cooldown — don't spam the same continuation trade
                last_fired = _QUANT_COOLDOWNS.get(sym.replace("/USDT","USDT"), 0)
                if time.time() - last_fired < _QUANT_COOLDOWN_S:
                    continue

                try:
                    df1h = _q_fetch(sym, "1h", 200)
                    df4h = _q_fetch(sym, "4h", 150)
                    df1d = _q_fetch(sym, "1d", 100)
                    if df1h is None or df4h is None or df1d is None:
                        continue

                    # Score on closed candles only; the last row of each
                    # frame is the still-forming bar. Its close is the live
                    # price used for entry.
                    live_price = float(df1h["Close"].iloc[-1])
                    df1h = _q_enrich(df1h.iloc[:-1])
                    df4h = _q_enrich(df4h.iloc[:-1])
                    df1d = _q_enrich(df1d.iloc[:-1])

                    sig = _q_score(sym, df1h, df4h, df1d, live_price=live_price)
                    if sig:
                        _fire_quant(self, sig)
                        found += 1

                except Exception as e:
                    print(f" [QUANT] {sym} error: {e}")

                time.sleep(1.0)  # gentle rate limit between coins

            print(f" [QUANT] Scan complete — {found} signals fired")
            time.sleep(300)   # 5 min between full sweeps

        except Exception as e:
            print(f" [QUANT] Loop error: {e}")
            time.sleep(60)


# ══════════════════════════════════════════════════════════════════════
#  TREND SCANNER — 4h Donchian breakout with chandelier trail
#
#  Entry (on a CLOSED 4h bar): close breaks the highest high (LONG) / lowest
#  low (SHORT) of the previous TREND_N bars, and the coin's own 4h trend
#  agrees (EMA50 above/below EMA200). Market entry right after the bar closes.
#  Exit: initial stop TREND_STOP_ATR × ATR(4h); then the stop trails
#  TREND_TRAIL_ATR × ATR behind the best price (ATR refreshed every scan).
#  No profit target; max hold TREND_MAX_HOLD_H (executor).
#
#  Backtest (Bitget, Dec 2023 – Dec 2026, 20 coins, taker fees + slippage,
#  funding where available, stop-first on ambiguous bars):
#    1,305 trades, 38% win, +0.15R avg, PF 1.32, positive in 2024/25/26 and
#    on both longs and shorts. Neighbouring parameters (N 30–50, trail 5–7 ATR)
#    give similar results. Random entries with the same exits: ~0.00R.
# ══════════════════════════════════════════════════════════════════════
_TREND_FIRED: dict = {}     # symbol -> open-time (ms) of the 4h bar it fired on
_TREND_TF_MS = 4 * 3600 * 1000


def _trend_eval(sym: str):
    """Returns dict(direction, price, atr, reason) for a fresh breakout on the
    last closed 4h bar, or None. Also returns the current ATR for trailing."""
    try:
        with _qex_lock:
            raw = _qex.fetch_ohlcv(sym + ":USDT", "4h", limit=1000)
    except Exception as e:
        print(f" [TREND] fetch {sym}: {e}")
        return None, None
    if not raw or len(raw) < 300:
        return None, None
    now_ms = time.time() * 1000
    if raw[-1][0] + _TREND_TF_MS > now_ms:          # drop the forming bar
        live_price = float(raw[-1][4])
        raw = raw[:-1]
    else:
        live_price = float(raw[-1][4])
    df = pd.DataFrame(raw, columns=["ts", "o", "h", "l", "c", "v"]).astype(float)
    c, h, l = df.c, df.h, df.l
    pc  = c.shift(1)
    tr  = pd.concat([h - l, (h - pc).abs(), (l - pc).abs()], axis=1).max(axis=1)
    atr = float(tr.ewm(com=13, adjust=False).mean().iloc[-1])
    e50 = float(c.ewm(span=50, adjust=False).mean().iloc[-1])
    e200 = float(c.ewm(span=200, adjust=False).mean().iloc[-1])
    hi_n = float(h.iloc[-TREND_N - 1:-1].max())
    lo_n = float(l.iloc[-TREND_N - 1:-1].min())
    last_close = float(c.iloc[-1])
    bar_ts     = int(df.ts.iloc[-1])
    bar_age_ms = now_ms - (bar_ts + _TREND_TF_MS)

    sig = None
    if last_close > hi_n and e50 > e200:
        sig = {"direction": "LONG", "reason": f"4h close {last_close:.6g} > {TREND_N}-bar high {hi_n:.6g}"}
    elif last_close < lo_n and e50 < e200:
        sig = {"direction": "SHORT", "reason": f"4h close {last_close:.6g} < {TREND_N}-bar low {lo_n:.6g}"}
    if sig:
        # Only act on a breakout that just closed (not one found after a restart
        # hours later), and only once per bar.
        if bar_age_ms > 60 * 60 * 1000 or _TREND_FIRED.get(sym) == bar_ts:
            sig = None
        else:
            sig.update({"price": live_price, "atr": atr, "bar_ts": bar_ts,
                        "trend": f"EMA50 {'>' if e50 > e200 else '<'} EMA200 (4h)"})
    return sig, atr


def _trend_scan_loop(self):
    """Background thread: scans all coins every 5 minutes for 4h breakouts,
    and refreshes the ATR used by open TREND positions' trailing stops."""
    if not _QUANT_DEPS or not _qex_available:
        print(" [TREND] Dependencies missing — trend scanner disabled")
        return
    dirs = {"LONG", "SHORT"} if TREND_DIRECTIONS == "BOTH" else {TREND_DIRECTIONS}
    print(f" [TREND] scanner started — directions {sorted(dirs)} | N={TREND_N} "
          f"stop={TREND_STOP_ATR}×ATR trail={TREND_TRAIL_ATR}×ATR")
    while True:
        try:
            fired = 0
            for sym in _TREND_COINS:                      # "BTC/USDT" format
                key = sym.replace("/", "")
                sig, atr = _trend_eval(sym)
                # keep open TREND trades' trail on the current ATR
                if atr:
                    for ex in self.executors:
                        t = ex.active_trades.get(sym)
                        if t and getattr(t, "regime", "") == "TREND":
                            t.trend_atr = atr
                if sig and sig["direction"] in dirs:
                    _TREND_FIRED[sym] = sig["bar_ts"]
                    _fire_trend(self, key, sym, sig)
                    fired += 1
                time.sleep(0.5)
            if fired:
                print(f" [TREND] scan complete — {fired} breakout(s)")
        except Exception as e:
            print(f" [TREND] loop error: {e}")
        time.sleep(300)


def _fire_trend(self, key: str, ex_symbol: str, sig: dict):
    d, price, atr = sig["direction"], sig["price"], sig["atr"]
    s = 1 if d == "LONG" else -1
    sl = price - s * TREND_STOP_ATR * atr
    print(f"  📈 TREND {d} {key} @ {price:.6g} atr={atr:.6g} | {sig['reason']}")
    opened = []
    for ex in self.executors:
        try:
            ok = ex.on_signal(Signal(
                symbol=ex_symbol, direction=d, entry=price, sl=sl,
                tp1=0.0, tp2=0.0, tp3=0.0, atr=atr, score=7.0, rr=0.0,
                regime="TREND", reasons=[sig["reason"], sig["trend"]],
                stop_mult=TREND_STOP_ATR, trail_mult=TREND_TRAIL_ATR))
            if ok:
                opened.append(ex)
        except Exception as e:
            print(f"  [TREND] Executor [{ex.label}] error: {e}")
    if not self.executors:
        tg(f"{BOT_NAME} 📈 <b>TREND {d} — {key}</b> (no executor)\n"
           f"Entry ~${price:.6g} | SL ${sl:.6g}\n<i>{sig['reason']}</i>")
    self._record_signal({
        "ts": datetime.now(timezone.utc).isoformat(),
        "symbol": key, "direction": d, "entry": price, "sl": sl, "tp": 0.0,
        "atr": round(atr, 8), "score": 7.0, "ml_prob": None,
        "outcome": None, "pnl_pct": None, "hold_min": None, "source": "TREND",
    }, ex_symbol, opened)
    for ex in opened:          # persist the DB link set by _record_signal
        t = ex.active_trades.get(ex_symbol)
        if t:
            ex._persist(t)


# Monkey-patch methods onto Scanner class
Scanner._fire_quant      = _fire_quant
Scanner._quant_scan_loop = _quant_scan_loop
Scanner._trend_scan_loop = _trend_scan_loop


if __name__ == "__main__":
    Scanner().run()
