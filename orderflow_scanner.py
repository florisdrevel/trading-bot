#!/usr/bin/env python3
"""
╔══════════════════════════════════════════════════════════════════╗
║   ORDERFLOW MOMENTUM SCANNER — v1.0                             ║
║   Real-time leading indicators, not lagging OHLCV               ║
╚══════════════════════════════════════════════════════════════════╝

EDGE SOURCE: Real-time orderflow + positioning data
These signals arrive BEFORE price moves, not after.

Signal fires when:
  1. Order book imbalance > 3:1 bid/ask pressure
  2. Large trades ($50k+) in signal direction last 5 min
  3. Real funding rate aligned (not extreme against)
  4. OI change in last 1h > +2% (new money) or < -3% (liquidations)
  5. BTC dominance momentum confirms direction
  6. Price near key level (VWAP or recent high/low)

This system also:
  - Logs every signal with all data points to SQLite
  - Trains ML model every 4h on logged outcomes
  - Runs two separate instances: LONG bot and SHORT bot
  - Auto-updates parameters when ML finds improvements
"""

import os, sys, time, json, sqlite3, threading
from datetime import datetime, timezone
from dataclasses import dataclass, asdict
from typing import Optional
import asyncio
import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# pandas_ta not needed — orderflow uses live API data only

# ══════════════════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════════════════
MODE = os.getenv("BOT_MODE", "LONG")   # "LONG" or "SHORT"

# ccxt Bitget client for market data (public, no auth needed)
import ccxt as _ccxt
_exchange = _ccxt.bitget({
    "enableRateLimit": True,
    "options": {"defaultType": "swap"},
    "timeout": 10000,
})

COINS = [
    "BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT","XRPUSDT",
    "ADAUSDT","AVAXUSDT","LINKUSDT","DOGEUSDT","LTCUSDT",
    "ARBUSDT","OPUSDT","INJUSDT","SUIUSDT","NEARUSDT",
    "APTUSDT","FETUSDT","UNIUSDT","AAVEUSDT","TAOUSDT",
]

# Signal thresholds (ML will tune these)
OB_IMBALANCE_MIN  = 3.0    # bid/ask ratio minimum
LARGE_TRADE_USD   = 50_000 # minimum trade size to count
LARGE_TRADE_COUNT = 2      # minimum large trades in 5 min
FUNDING_MAX_LONG  = 0.0003 # max funding for longs (0.03%)
FUNDING_MIN_SHORT =-0.0001 # min funding for shorts
OI_CHANGE_LONG    = 0.005  # OI must increase 0.5% for longs (was 1.5%)
OI_CHANGE_SHORT   =-0.005  # OI must decrease 0.5% for shorts (was 2%)
VWAP_DISTANCE_MAX = 0.015  # within 1.5% of VWAP (was 0.8%)

# Risk (per trade)
RISK_PCT   = 0.01
SL_PCT     = 0.008  # 0.8% — tight, orderflow reversal = wrong fast
TP_PCT     = 0.016  # 1.6% — 2:1 R/R
MAX_HOLD_M = 60     # 60 minute max hold
MAX_POS    = 5
COOLDOWN_S = 1800   # 30 min per coin

# ML retraining
ML_RETRAIN_EVERY = 14400  # 4 hours
ML_MIN_SAMPLES   = 100    # need 100 trades before ML activates

# Debug — set VERBOSE=1 in Railway Variables to see per-coin rejection reasons
VERBOSE = os.getenv("VERBOSE", "0") == "1"

# Persistent storage — Railway volume at /app/data/ or fallback to /tmp/
_DATA_DIR = os.getenv("DATA_DIR", "/app/data" if os.path.isdir("/app/data") else "/tmp")
os.makedirs(_DATA_DIR, exist_ok=True)
os.makedirs(os.path.join(_DATA_DIR, "models"), exist_ok=True)
DB_PATH    = os.getenv("DB_PATH", os.path.join(_DATA_DIR, f"orderflow_{MODE.lower()}.db"))
MODELS_DIR = os.path.join(_DATA_DIR, "models")

# ── BTC Macro Regime Filter ──────────────────────────────────────
_btc_regime_cache = {"regime": "BULL", "ts": 0}

def get_btc_regime() -> str:
    """BULL/BEAR based on BTC vs 200-day MA via ccxt. Cached 4h."""
    global _btc_regime_cache
    if time.time() - _btc_regime_cache["ts"] < 14400:
        return _btc_regime_cache["regime"]
    try:
        ohlcv = _exchange.fetch_ohlcv("BTC/USDT:USDT", "1d", limit=201)
        if len(ohlcv) >= 200:
            closes = [k[4] for k in ohlcv]
            ma200  = sum(closes[-200:]) / 200
            price  = closes[-1]
            regime = "BULL" if price > ma200 else "BEAR"
            _btc_regime_cache = {"regime": regime, "ts": time.time()}
            print(f"  [Regime] BTC ${price:,.0f} vs MA200 ${ma200:,.0f} → {regime}")
            return regime
    except Exception as e:
        print(f"  [Regime error] {e}")
    return _btc_regime_cache["regime"]


# ── Signal dataclass (fallback if trade_executor import fails) ───
try:
    from trade_executor import Signal
except Exception:
    from dataclasses import dataclass as _dc
    @_dc
    class Signal:
        symbol: str; direction: str; entry: float
        sl: float; tp1: float; tp2: float; tp3: float
        atr: float = 0.0; score: float = 7.0; rr: float = 2.0
        regime: str = "TRENDING"; reasons: list = None
        def __post_init__(self):
            if self.reasons is None: self.reasons = []

# ══════════════════════════════════════════════════════════════════
#  DATABASE — logs every signal and outcome for ML training
# ══════════════════════════════════════════════════════════════════
def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS signals (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            ts          TEXT,
            symbol      TEXT,
            direction   TEXT,
            entry       REAL,
            sl          REAL,
            tp          REAL,
            ob_ratio    REAL,
            large_trades INTEGER,
            funding     REAL,
            oi_change   REAL,
            btc_dom_mom REAL,
            vwap_dist   REAL,
            ml_prob     REAL,
            outcome     TEXT,
            pnl_pct     REAL,
            hold_min    REAL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS ml_params (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            ts          TEXT,
            params      TEXT,
            sharpe      REAL,
            win_rate    REAL,
            n_trades    INTEGER
        )
    """)
    conn.commit()
    conn.close()

def log_signal(sig_data: dict):
    conn = sqlite3.connect(DB_PATH)
    cols = ",".join(sig_data.keys())
    vals = ",".join(["?" for _ in sig_data])
    conn.execute(f"INSERT INTO signals ({cols}) VALUES ({vals})",
                 list(sig_data.values()))
    conn.commit()
    conn.close()

def update_outcome(signal_id: int, outcome: str, pnl_pct: float, hold_min: float):
    conn = sqlite3.connect(DB_PATH)
    conn.execute("UPDATE signals SET outcome=?, pnl_pct=?, hold_min=? WHERE id=?",
                 (outcome, pnl_pct, hold_min, signal_id))
    conn.commit()
    conn.close()

# ══════════════════════════════════════════════════════════════════
#  DATA SOURCES — real-time, leading indicators
# ══════════════════════════════════════════════════════════════════

def get_orderbook_imbalance(symbol: str) -> float:
    """
    Fetch order book via ccxt Bitget (proven to work on Railway).
    symbol format: BTCUSDT -> BTC/USDT:USDT
    Ratio > 3.0 = strong buy pressure, < 0.33 = strong sell pressure
    """
    try:
        # Convert BTCUSDT -> BTC/USDT:USDT for ccxt
        base = symbol.replace("USDT", "")
        ccxt_sym = f"{base}/USDT:USDT"
        ob = _exchange.fetch_order_book(ccxt_sym, limit=20)
        bids = ob.get("bids", [])
        asks = ob.get("asks", [])
        if not bids or not asks: return 1.0
        bid_vol = sum(float(b[0]) * float(b[1]) for b in bids)
        ask_vol = sum(float(a[0]) * float(a[1]) for a in asks)
        if ask_vol <= 0: return 1.0
        return round(bid_vol / ask_vol, 3)
    except Exception as e:
        print(f"  [OB error] {symbol}: {e}")
        return 1.0

def get_large_trades(symbol: str, min_usd: float = 50_000, minutes: int = 5) -> dict:
    """Fetch recent trades via ccxt and count large orders."""
    try:
        base = symbol.replace("USDT", "")
        ccxt_sym = f"{base}/USDT:USDT"
        trades = _exchange.fetch_trades(ccxt_sym, limit=200)
        cutoff = time.time() - minutes * 60
        buy_c=0; sell_c=0; buy_v=0.0; sell_v=0.0
        for t in trades:
            if t["timestamp"] and t["timestamp"]/1000 < cutoff: continue
            usd_val = float(t["price"]) * float(t["amount"])
            if usd_val < min_usd: continue
            if t["side"] == "buy":
                buy_c += 1; buy_v += usd_val
            else:
                sell_c += 1; sell_v += usd_val
        return {"buy_count":buy_c,"sell_count":sell_c,
                "buy_vol":buy_v,"sell_vol":sell_v}
    except Exception as e:
        print(f"  [trades error] {symbol}: {e}")
        return {"buy_count":0,"sell_count":0,"buy_vol":0,"sell_vol":0}


def get_funding_rate(symbol: str) -> float:
    """Fetch funding rate via ccxt."""
    try:
        base = symbol.replace("USDT", "")
        ccxt_sym = f"{base}/USDT:USDT"
        fr = _exchange.fetch_funding_rate(ccxt_sym)
        return float(fr.get("fundingRate", 0))
    except:
        return 0.0


def get_oi_change(symbol: str) -> float:
    """Open interest change via ccxt."""
    try:
        base = symbol.replace("USDT", "")
        ccxt_sym = f"{base}/USDT:USDT"
        # fetch OI history - last 2 readings
        oi_hist = _exchange.fetch_open_interest_history(
            ccxt_sym, timeframe="1h", limit=2
        )
        if len(oi_hist) < 2: return 0.0
        oi_now  = float(oi_hist[-1]["openInterestValue"])
        oi_prev = float(oi_hist[-2]["openInterestValue"])
        if oi_prev <= 0: return 0.0
        return round((oi_now - oi_prev) / oi_prev, 4)
    except:
        return 0.0


def get_btc_dominance_momentum() -> float:
    """BTC vs ETH 24h performance delta via ccxt."""
    try:
        btc = _exchange.fetch_ticker("BTC/USDT:USDT")
        eth = _exchange.fetch_ticker("ETH/USDT:USDT")
        btc_chg = float(btc.get("percentage", 0) or 0)
        eth_chg = float(eth.get("percentage", 0) or 0)
        return round(btc_chg - eth_chg, 3)
    except:
        return 0.0
