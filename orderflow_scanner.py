#!/usr/bin/env python3
"""
ORDERFLOW MOMENTUM SCANNER — v2.2
Uses ccxt for all market data (works on Railway).
Long bot: BOT_MODE=LONG (default)
Short bot: BOT_MODE=SHORT

v2.1 changes:
 - OB_IMBALANCE_MIN lowered 3.0 → 1.5  (triggers on realistic OB data)
 - LARGE_TRADE_USD   lowered 50k → 20k
 - LARGE_TRADE_COUNT lowered 2   → 1
 - Added _track_outcomes() background thread so ML warmup counter increments
 - VERBOSE defaults to "1" so gate rejections are visible in Railway logs

v2.2 changes:
 - HTF reversal bias filter: 1h EMA20 + RSI on BTC (refreshed every 30min)
   LONG signals require BEARISH HTF + oversold conditions (hunting bottoms)
   SHORT signals require BULLISH HTF + overbought conditions (hunting tops)
 - Extension gate: price must be ≥1.5% extended from 1h EMA20 (reversal setup)
 - News blackout: blocks 15min before / 10min after high-impact macro events
   FOMC live: 30min full blackout. Post-news reversal flow allowed after 10min.
"""

import os, sys, time, json, sqlite3, threading
from datetime import datetime, timezone, timedelta
from dataclasses import dataclass
import pandas as pd
import numpy as np
import requests
import ccxt

# ── Config ────────────────────────────────────────────────────────
MODE    = os.getenv("BOT_MODE", "LONG")
VERBOSE = os.getenv("VERBOSE", "1") == "1"   # changed default to 1

COINS = [
    "BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT","XRPUSDT",
    "ADAUSDT","AVAXUSDT","LINKUSDT","DOGEUSDT","LTCUSDT",
    "ARBUSDT","OPUSDT","INJUSDT","SUIUSDT","NEARUSDT",
    "APTUSDT","FETUSDT","UNIUSDT","AAVEUSDT","TAOUSDT",
]

# ── Tuned signal thresholds ───────────────────────────────────────
# OB: lowered from 3.0 → 1.5 to match real observed data (0.39–2.42)
# For LONG:  ob >= 1.5   (bids dominate by 50%)
# For SHORT: ob <= 0.667 (asks dominate by 50%)
OB_IMBALANCE_MIN  = 2.0   # raised from 1.5 — filters marginal signals

# Large trades: lowered to get data flowing for ML warmup
# $5k catches real institutional flow on most alts in a 5-min window
LARGE_TRADE_USD   = 15_000    # raised from 5k — $15k filters noise
LARGE_TRADE_COUNT = 2         # restored — requires 2 confirming trades

FUNDING_MAX_LONG  = 0.0003
FUNDING_MIN_SHORT =-0.0001
OI_CHANGE_LONG    = 0.001   # was 0.005 — OI rising 0.1% for LONG
OI_CHANGE_SHORT   =-0.001   # was -0.005 — OI falling 0.1% for SHORT
VWAP_DISTANCE_MAX = 0.030   # raised from 0.015 — 1.5% was too tight for trending markets

SL_PCT     = 0.008
TP_PCT     = 0.016
MAX_HOLD_M = 60
MAX_POS    = 5
RISK_PCT   = 0.01
COOLDOWN_S = 3600  # raised to 60min — prevents rapid re-entry on same coin

ML_RETRAIN_EVERY = 14400
ML_MIN_SAMPLES   = 100

_DATA_DIR  = os.getenv("DATA_DIR", "/app/data" if os.path.isdir("/app/data") else "/tmp")
os.makedirs(_DATA_DIR, exist_ok=True)
os.makedirs(os.path.join(_DATA_DIR, "models"), exist_ok=True)
DB_PATH    = os.getenv("DB_PATH", os.path.join(_DATA_DIR, f"orderflow_{MODE.lower()}.db"))
MODELS_DIR = os.path.join(_DATA_DIR, "models")

ORDERFLOW_FEATURES = ["ob_ratio","large_trades","funding","oi_change","btc_dom_mom","vwap_dist"]
OHLCV_FEATURES = [
    "rsi","rsi_slope","rsi_extreme","atr_ratio","vol_ratio","vol_spike","vol_accel",
    "dist_ema20","dist_ema200","vwap_dist","body_ratio","lower_wick_ratio",
    "upper_wick_ratio","is_green","consec_bars","funding_proxy",
    "hour","is_ny","is_asia","is_london",
]

# ── ccxt exchange (public, no auth needed for market data) ────────
_ex = ccxt.bitget({
    "enableRateLimit": True,
    "options": {"defaultType": "swap"},
    "timeout": 8000,
})

def _sym(symbol):
    """BTCUSDT -> BTC/USDT:USDT"""
    return symbol.replace("USDT","") + "/USDT:USDT"

# ── BTC regime cache (daily MA200) ───────────────────────────────
_btc_regime_cache = {"regime": "BULL", "ts": 0}

# ── HTF bias cache (1h EMA20 + RSI — refreshed every 30 min) ─────
# bias: "BULLISH" | "BEARISH" | "NEUTRAL"
# extended: True when price is ≥1.5% from EMA20 (overextended = reversal ripe)
_htf_cache = {"bias": "NEUTRAL", "extended": False, "rsi": 50.0,
              "ema20": 0.0, "price": 0.0, "ts": 0}

# ── High-impact news blackout calendar ────────────────────────────
# Format: (month, day, hour_utc, minute_utc, label, blackout_pre_min, blackout_post_min)
# Update monthly. Times are release times in UTC.
# Pre-window: block N min before. Post-window: block N min after.
# FOMC press conference gets wider post-window (random 30min moves).
_NEWS_FALLBACK = [
    # Hardcoded fallback — used when FINNHUB_API_KEY not set or API unavailable
    # (month, day, hour_utc, minute_utc, label, pre_min, post_min)
    (4,  2, 12, 30, "US Jobs Report",        15, 10),
    (4,  9, 18,  0, "FOMC Minutes",           15, 30),
    (4, 10, 12, 30, "US CPI",                 15, 10),
    (4, 16, 12, 30, "US Retail Sales",        15, 10),
    (4, 30, 12, 30, "US GDP",                 15, 10),
    (5,  2, 12, 30, "US Jobs Report",         15, 10),
    (5,  7, 18,  0, "FOMC Decision",          15, 30),
    (5,  7, 18, 30, "FOMC Press Conference",  15, 30),
    (5, 13, 12, 30, "US CPI",                 15, 10),
    (5, 15, 12, 30, "US Retail Sales",        15, 10),
    (5, 29, 12, 30, "US GDP",                 15, 10),
]

# FOMC keywords — these events get a wider 30min post-blackout window
_FOMC_KEYWORDS = ["fomc", "federal reserve", "fed decision", "powell",
                  "interest rate decision", "monetary policy"]

# ── ML model globals ───────────────────────────────────────────────
_long_model  = None
_short_model = None
_long_meta   = {}
_short_meta  = {}

# ── Telegram ───────────────────────────────────────────────────────
def tg(msg: str):
    token   = os.getenv("TELEGRAM_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print(f"[TG] {msg[:100]}")
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": msg, "parse_mode": "HTML"},
            timeout=10
        )
    except Exception as e:
        print(f"[TG error] {e}")

# ── Signal (fallback if trade_executor import fails) ──────────────
try:
    from trade_executor import Signal
except Exception:
    from dataclasses import dataclass as _dc, field as _field
    @_dc
    class Signal:
        symbol: str; direction: str; entry: float
        sl: float; tp1: float; tp2: float; tp3: float
        atr: float=0.0; score: float=7.0; rr: float=2.0
        regime: str="TRENDING"; reasons: list=None
        def __post_init__(self):
            if self.reasons is None: self.reasons=[]

# ── Database ───────────────────────────────────────────────────────
def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""CREATE TABLE IF NOT EXISTS signals (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts TEXT, symbol TEXT, direction TEXT,
        entry REAL, sl REAL, tp REAL,
        ob_ratio REAL, large_trades INTEGER, funding REAL,
        oi_change REAL, btc_dom_mom REAL, vwap_dist REAL,
        ml_prob REAL, outcome TEXT, pnl_pct REAL, hold_min REAL
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS ml_params (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts TEXT, params TEXT, sharpe REAL, win_rate REAL, n_trades INTEGER
    )""")
    conn.commit(); conn.close()

def log_signal(data: dict):
    try:
        conn = sqlite3.connect(DB_PATH)
        cols = ",".join(data.keys())
        vals = ",".join(["?"]*len(data))
        conn.execute(f"INSERT INTO signals ({cols}) VALUES ({vals})", list(data.values()))
        conn.commit(); conn.close()
    except: pass

def update_outcome(sig_id: int, outcome: str, pnl: float, hold: float):
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.execute("UPDATE signals SET outcome=?,pnl_pct=?,hold_min=? WHERE id=?",
                     (outcome, pnl, hold, sig_id))
        conn.commit(); conn.close()
    except: pass

def count_completed():
    try:
        conn = sqlite3.connect(DB_PATH)
        n = conn.execute("SELECT COUNT(*) FROM signals WHERE outcome IS NOT NULL").fetchone()[0]
        conn.close(); return n
    except: return 0

# ── Market data via ccxt ───────────────────────────────────────────
def get_ob(symbol: str) -> float:
    try:
        ob = _ex.fetch_order_book(_sym(symbol), limit=20)
        bids = ob.get("bids", []); asks = ob.get("asks", [])
        if not bids or not asks: return 1.0
        bv = sum(float(b[0])*float(b[1]) for b in bids)
        av = sum(float(a[0])*float(a[1]) for a in asks)
        return round(bv/av, 3) if av > 0 else 1.0
    except Exception as e:
        if VERBOSE: print(f"  [OB err] {symbol}: {e}")
        return 1.0

def get_large_trades(symbol: str) -> dict:
    try:
        trades = _ex.fetch_trades(_sym(symbol), limit=200)
        cutoff = time.time() - 300  # 5 min
        bc=0; sc=0; bv=0.0; sv=0.0
        for t in trades:
            if t["timestamp"] and t["timestamp"]/1000 < cutoff: continue
            usd = float(t["price"]) * float(t["amount"])
            if usd < LARGE_TRADE_USD: continue
            if t["side"] == "buy": bc+=1; bv+=usd
            else: sc+=1; sv+=usd
        return {"buy_count":bc,"sell_count":sc,"buy_vol":bv,"sell_vol":sv}
    except: return {"buy_count":0,"sell_count":0,"buy_vol":0,"sell_vol":0}

def get_funding(symbol: str) -> float:
    try:
        fr = _ex.fetch_funding_rate(_sym(symbol))
        return float(fr.get("fundingRate", 0) or 0)
    except: return 0.0

def get_oi_change(symbol: str) -> float:
    """OI change proxy from ticker info — avoids hanging API calls."""
    try:
        ticker = _ex.fetch_ticker(_sym(symbol))
        info = ticker.get("info", {})
        oi = float(info.get("openInterest", 0) or 0)
        chg = float(info.get("openInterestChg", 0) or 0)
        if oi > 0 and chg != 0:
            return round(chg / oi, 4)
        return 0.0  # neutral: missing data should not block signals
    except: return 0.0

def get_vwap(symbol: str) -> float:
    """Returns session VWAP (last 4h on 5m bars = 48 candles).
    Using 24h VWAP (288 candles) caused signals to fail G5 during trending
    sessions where price legitimately stays far from the daily average.
    4h session VWAP is more responsive and relevant for intraday momentum.
    """
    try:
        ohlcv = _ex.fetch_ohlcv(_sym(symbol), "5m", limit=48)  # 4h session
        if not ohlcv: return 0.0
        tp_vol = sum(((k[2]+k[3]+k[4])/3)*k[5] for k in ohlcv)
        vol    = sum(k[5] for k in ohlcv)
        return tp_vol/vol if vol > 0 else 0.0
    except: return 0.0

def get_btc_dom() -> float:
    try:
        btc = _ex.fetch_ticker("BTC/USDT:USDT")
        eth = _ex.fetch_ticker("ETH/USDT:USDT")
        return round(float(btc.get("percentage",0) or 0) - float(eth.get("percentage",0) or 0), 3)
    except: return 0.0

def get_btc_regime() -> str:
    global _btc_regime_cache
    if time.time() - _btc_regime_cache["ts"] < 14400:
        return _btc_regime_cache["regime"]
    try:
        ohlcv = _ex.fetch_ohlcv("BTC/USDT:USDT", "1d", limit=201)
        if len(ohlcv) >= 200:
            closes = [k[4] for k in ohlcv]
            ma200  = sum(closes[-200:]) / 200
            regime = "BULL" if closes[-1] > ma200 else "BEAR"
            _btc_regime_cache = {"regime": regime, "ts": time.time()}
            print(f"  [Regime] BTC ${closes[-1]:,.0f} vs MA200 ${ma200:,.0f} → {regime}")
            return regime
    except Exception as e:
        print(f"  [Regime err] {e}")
    return _btc_regime_cache["regime"]

# ── ML ─────────────────────────────────────────────────────────────
def load_ml_models():
    global _long_model, _short_model, _long_meta, _short_meta
    try:
        import pickle, glob
        base = os.path.dirname(os.path.abspath(__file__))
        for mode, gvar, mvar in [("long",  "_long_model",  "_long_meta"),
                                   ("short", "_short_model", "_short_meta")]:
            paths = [
                os.path.join(MODELS_DIR, f"{mode}_model.pkl"),
                os.path.join(base, "models", f"{mode}_model.pkl"),
                f"/app/models/{mode}_model.pkl",
            ]
            for p in paths:
                if os.path.exists(p):
                    with open(p, "rb") as f:
                        data = pickle.load(f)
                    if mode == "long":
                        _long_model = data["model"]; _long_meta = data.get("meta", {})
                    else:
                        _short_model = data["model"]; _short_meta = data.get("meta", {})
                    n   = data.get("meta", {}).get("n_samples", "?")
                    auc = data.get("meta", {}).get("auc", 0)
                    ft  = "orderflow" if data.get("meta",{}).get("features")==ORDERFLOW_FEATURES else "OHLCV"
                    print(f"✅ {mode.title()} ML loaded ({n:,} samples, AUC={auc:.3f}, {ft})")
                    break
        if not _long_model and not _short_model:
            print("⚠️  No ML models found — scanning without ML filter")
    except Exception as e:
        print(f"⚠️  ML load error: {e}")

def ml_score(direction: str, features: dict) -> float:
    model = _long_model if direction == "LONG" else _short_model
    meta  = _long_meta  if direction == "LONG" else _short_meta
    if model is None: return 0.5
    try:
        stored = meta.get("features", OHLCV_FEATURES)
        feat_order = stored if stored else OHLCV_FEATURES
        X = np.array([[features.get(f, 0.0) for f in feat_order]], dtype=np.float32)
        return float(model.predict_proba(X)[0][1])
    except: return 0.5

def retrain_ml(db_path, models_dir, mode):
    """Retrain on live orderflow outcomes and save."""
    try:
        import pandas as pd
        from xgboost import XGBClassifier
        from sklearn.model_selection import cross_val_score
        from sklearn.calibration import CalibratedClassifierCV
        import pickle

        conn = sqlite3.connect(db_path)
        df = pd.read_sql("SELECT * FROM signals WHERE outcome IS NOT NULL", conn)
        conn.close()

        if len(df) < ML_MIN_SAMPLES:
            print(f"  [ML] Need {ML_MIN_SAMPLES - len(df)} more trades")
            return

        X = df[ORDERFLOW_FEATURES].fillna(0).values
        y = (df["outcome"] == "WIN").astype(int).values
        pos_w = (y==0).sum() / max((y==1).sum(), 1)

        base_m = XGBClassifier(n_estimators=200, max_depth=4,
                               scale_pos_weight=pos_w,
                               use_label_encoder=False,
                               eval_metric="auc", random_state=42)
        scores = cross_val_score(base_m, X, y, cv=5, scoring="roc_auc")
        auc = scores.mean()
        print(f"  [ML] AUC={auc:.3f} on {len(df)} trades")

        if auc > 0.55:
            cal = CalibratedClassifierCV(base_m, cv=5, method="isotonic")
            cal.fit(X, y)
            path = os.path.join(models_dir, f"live_{mode.lower()}_model.pkl")
            with open(path, "wb") as f:
                pickle.dump({"model": cal, "meta": {
                    "features": ORDERFLOW_FEATURES,
                    "n_trades": len(df), "auc": auc,
                    "trained_at": datetime.now(timezone.utc).isoformat(),
                }}, f)
            # Update global
            if mode == "LONG": globals()["_long_model"] = cal; globals()["_long_meta"]["features"] = ORDERFLOW_FEATURES
            else:              globals()["_short_model"] = cal; globals()["_short_meta"]["features"] = ORDERFLOW_FEATURES
            tg(f"🧠 <b>ML Updated [{mode}]</b>\nTrades: {len(df)} | AUC: {auc:.3f}")
    except Exception as e:
        print(f"  [ML retrain err] {e}")

# ── HTF Reversal Bias ─────────────────────────────────────────────
def get_htf_bias() -> dict:
    """
    Computes BTC 1h bias for reversal hunting. Refreshed every 30 minutes.

    BULLISH bias  = price above 1h EMA20  → hunt SHORTs (fade the uptrend)
    BEARISH bias  = price below 1h EMA20  → hunt LONGs  (fade the downtrend)
    NEUTRAL       = price within 0.3% of EMA20 — too choppy, skip

    Extended flag = price ≥1.5% from EMA20 — overextended = reversal ripe
    RSI: require >55 for short setups, <45 for long setups (exhaustion confirmation)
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
        k_ema = 2 / (20 + 1)
        ema   = sum(closes[:20]) / 20
        for c in closes[20:]:
            ema = c * k_ema + ema * (1 - k_ema)
        # RSI14
        gains, losses = [], []
        for i in range(-14, 0):
            diff = closes[i] - closes[i-1]
            gains.append(max(diff, 0))
            losses.append(max(-diff, 0))
        avg_gain = sum(gains) / 14
        avg_loss = sum(losses) / 14
        rsi = 100 - (100 / (1 + avg_gain / avg_loss)) if avg_loss > 0 else 50.0
        # Bias
        dist_pct = (price - ema) / ema
        if   dist_pct >  0.003: bias = "BULLISH"
        elif dist_pct < -0.003: bias = "BEARISH"
        else:                    bias = "NEUTRAL"
        extended = abs(dist_pct) >= 0.015
        result = {"bias": bias, "extended": extended, "rsi": round(rsi, 1),
                  "ema20": round(ema, 2), "price": round(price, 2), "ts": time.time()}
        _htf_cache = result
        print(f"  [HTF] BTC ${price:,.0f} | EMA20 ${ema:,.0f} | "
              f"dist {dist_pct*100:+.2f}% | RSI {rsi:.0f} | "
              f"Bias: {bias} | Extended: {extended}")
        return result
    except Exception as e:
        print(f"  [HTF err] {e}")
        return _htf_cache


def _fetch_news_events() -> list:
    """
    Fetch next 7 days of high-impact US economic events from FinnHub.
    Returns list of dicts: {dt, label, pre_min, post_min}
    Falls back to _NEWS_FALLBACK if API key missing or request fails.
    Requires FINNHUB_API_KEY in environment (free at finnhub.io).
    """
    api_key = os.getenv("FINNHUB_API_KEY", "")
    if not api_key:
        # Build fallback list from hardcoded calendar
        now = datetime.now(timezone.utc)
        events = []
        for month, day, hour, minute, label, pre_min, post_min in _NEWS_FALLBACK:
            try:
                dt = datetime(now.year, month, day, hour, minute, tzinfo=timezone.utc)
                events.append({"dt": dt, "label": label,
                               "pre_min": pre_min, "post_min": post_min})
            except ValueError:
                pass
        print(f"  [News] No FINNHUB_API_KEY — using {len(events)} hardcoded events")
        return events

    try:
        now       = datetime.now(timezone.utc)
        date_from = now.strftime("%Y-%m-%d")
        date_to   = (now + timedelta(days=7)).strftime("%Y-%m-%d")
        r = requests.get(
            "https://finnhub.io/api/v1/calendar/economic",
            params={"from": date_from, "to": date_to, "token": api_key},
            timeout=10
        )
        data   = r.json()
        raw    = data.get("economicCalendar", [])
        events = []
        for e in raw:
            # Only US high-impact events (impact == 3)
            if e.get("country", "").upper() != "US":
                continue
            if int(e.get("impact", 0) or 0) < 3:
                continue
            try:
                dt    = datetime.fromisoformat(
                    e["time"].replace("Z", "+00:00"))
                label = e.get("event", "Unknown event")
                # FOMC events get wider post-blackout window
                is_fomc = any(kw in label.lower() for kw in _FOMC_KEYWORDS)
                post_min = 30 if is_fomc else 10
                events.append({"dt": dt, "label": label,
                               "pre_min": 15, "post_min": post_min})
            except Exception:
                continue
        print(f"  [News] Fetched {len(events)} high-impact US events "
              f"(next 7 days) from FinnHub")
        return events
    except Exception as e:
        print(f"  [News] FinnHub fetch failed: {e} — using hardcoded fallback")
        return _fetch_news_events.__wrapped_fallback__()


def _news_fallback_events() -> list:
    now = datetime.now(timezone.utc)
    events = []
    for month, day, hour, minute, label, pre_min, post_min in _NEWS_FALLBACK:
        try:
            dt = datetime(now.year, month, day, hour, minute, tzinfo=timezone.utc)
            events.append({"dt": dt, "label": label,
                           "pre_min": pre_min, "post_min": post_min})
        except ValueError:
            pass
    return events


def _refresh_news_cache():
    """Refresh the news cache every 6 hours."""
    global _NEWS_CACHE
    if time.time() - _NEWS_CACHE["ts"] < 21600:  # 6 hour cache
        return
    try:
        events = _fetch_news_events()
    except Exception:
        events = _news_fallback_events()
    _NEWS_CACHE = {"events": events, "ts": time.time()}
    print(f"  [News] Cache refreshed — {len(events)} events loaded")


def is_news_blackout() -> tuple:
    """
    Returns (blocked: bool, reason: str).
    Auto-fetches calendar from FinnHub every 6 hours.
    Blocks pre-event (unpredictable spike) and brief post-event (noise).
    Allows trading AFTER blackout — best reversal flow often starts there.
    """
    _refresh_news_cache()
    now = datetime.now(timezone.utc)
    for event in _NEWS_CACHE["events"]:
        diff_min = (now - event["dt"]).total_seconds() / 60
        pre_min  = event["pre_min"]
        post_min = event["post_min"]
        if -pre_min <= diff_min <= post_min:
            label = event["label"]
            if diff_min < 0:
                reason = f"{label} in {abs(diff_min):.0f}min — pre-event blackout"
            else:
                reason = f"{label} {diff_min:.0f}min ago — post-event blackout"
            return True, reason
    return False, ""


# ── Main scanner ───────────────────────────────────────────────────
class Scanner:
    def __init__(self):
        init_db()
        self.cooldowns   = {}
        self.cycle       = 0
        self.last_hb     = time.time()
        self.last_train  = 0
        self.last_summary= 0
        self.executor    = None
        self._init_exec()
        load_ml_models()

    def _init_exec(self):
        try:
            from trade_executor import TradeExecutor
            self.executor = TradeExecutor()
            print(f"✅ Executor connected [{MODE} mode]")
        except Exception as e:
            print(f"⚠️  Executor: {e}")

    def _cool(self, sym): return time.time() - self.cooldowns.get(sym, 0) < COOLDOWN_S

    def _opposite_active(self, sym, direction):
        """True if the OTHER bot direction has an active position on this symbol.

        Two-layer check:
        1. Shared lock file written by whichever bot last fired on this symbol
        2. Direct Bitget position query — the definitive source of truth
        """
        # Layer 1: lock file (fast, local)
        try:
            lock_path = os.path.join(_DATA_DIR, f"active_{sym}.json")
            if os.path.exists(lock_path):
                with open(lock_path) as f:
                    data = json.load(f)
                if data.get("direction") != direction:
                    age = time.time() - data.get("ts", 0)
                    if age < COOLDOWN_S * 2:
                        print(f"  [{sym}] ❌ Correlation block (lock file) — {data.get('direction')} active")
                        return True
        except: pass

        # Layer 2: live Bitget position check (definitive)
        # Both bots share one account — if any position is open on this symbol
        # in the opposite direction, block regardless of lock file state
        try:
            import ccxt as _ccxt
            _chk_ex = _ccxt.bitget({
                "apiKey":     os.getenv("BITGET_API_KEY", ""),
                "secret":     os.getenv("BITGET_SECRET_KEY", ""),
                "password":   os.getenv("BITGET_PASSPHRASE", ""),
                "enableRateLimit": True,
                "options": {"defaultType": "swap"},
            })
            positions = _chk_ex.fetch_positions([_sym(sym)])
            for p in positions:
                if float(p.get("contracts", 0) or 0) > 0:
                    pos_side = p.get("side", "").upper()  # "long" or "short"
                    if pos_side and pos_side != direction:
                        print(f"  [{sym}] ❌ Correlation block (Bitget) — {pos_side} position open")
                        return True
        except Exception as e:
            if VERBOSE: print(f"  [CorrelCheck] {sym}: {e}")
        return False

    def _write_active(self, sym, direction):
        """Write shared lock so the other bot knows this symbol/direction is active."""
        try:
            lock_path = os.path.join(_DATA_DIR, f"active_{sym}.json")
            with open(lock_path, "w") as f:
                json.dump({"direction": direction, "ts": time.time(), "mode": MODE}, f)
        except: pass

    def _track_outcomes(self):
        """
        Background thread — polls open signals every 60 s and marks WIN/LOSS.
        This is what increments the ML warmup counter toward 100/100.
        WIN  = price hit TP within MAX_HOLD_M minutes
        LOSS = price hit SL within MAX_HOLD_M minutes
        EXP  = neither hit; mark WIN/LOSS based on final PnL at expiry
        """
        print("  [OutcomeTracker] started")
        _processing = set()  # guard against concurrent duplicate processing
        while True:
            try:
                conn = sqlite3.connect(DB_PATH)
                open_sigs = conn.execute(
                    "SELECT id, symbol, direction, entry, sl, tp, ts "
                    "FROM signals WHERE outcome IS NULL"
                ).fetchall()
                conn.close()
                # Filter out any already being processed this loop
                open_sigs = [s for s in open_sigs if s[0] not in _processing]

                for sig_id, symbol, direction, entry, sl, tp, ts_str in open_sigs:
                    _processing.add(sig_id)
                    # Parse age
                    try:
                        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                        age_min = (datetime.now(timezone.utc) - ts).total_seconds() / 60
                    except:
                        age_min = 0

                    # Get current price
                    try:
                        tick  = _ex.fetch_ticker(_sym(symbol))
                        price = float(tick.get("last", entry) or entry)
                    except:
                        continue  # skip this tick, retry next loop

                    # Evaluate outcome
                    # Guard: skip if sl/tp weren't written yet (race condition)
                    if sl == 0 or tp == 0:
                        continue

                    # Guard: don't evaluate for at least 2 minutes after signal
                    if age_min < 2:
                        continue

                    hit_tp  = (direction == "LONG"  and price >= tp) or \
                              (direction == "SHORT" and price <= tp)
                    hit_sl  = (direction == "LONG"  and price <= sl) or \
                              (direction == "SHORT" and price >= sl)
                    expired = age_min >= MAX_HOLD_M

                    if hit_tp:
                        pnl = TP_PCT if direction == "LONG" else TP_PCT
                        update_outcome(sig_id, "WIN", pnl, age_min)
                        _processing.discard(sig_id)
                        print(f"  [Outcome] ✅ WIN  {symbol} +{pnl*100:.2f}% in {age_min:.0f}m")
                    elif hit_sl:
                        pnl = -SL_PCT
                        update_outcome(sig_id, "LOSS", pnl, age_min)
                        _processing.discard(sig_id)
                        print(f"  [Outcome] ❌ LOSS {symbol} {pnl*100:.2f}% in {age_min:.0f}m")
                    elif expired:
                        pnl = (price - entry) / entry if direction == "LONG" \
                              else (entry - price) / entry
                        outcome = "WIN" if pnl > 0 else "LOSS"
                        update_outcome(sig_id, outcome, pnl, age_min)
                        _processing.discard(sig_id)
                        print(f"  [Outcome] ⏱ EXP  {symbol} {outcome} {pnl*100:+.2f}% after {age_min:.0f}m")
                    else:
                        # Still open — remove from processing so next loop re-evaluates
                        _processing.discard(sig_id)

            except Exception as e:
                print(f"  [OutcomeTracker err] {e}")

            time.sleep(60)

    def check(self, symbol: str):
        try:
            # Gate 1: Order book imbalance
            # Threshold: 1.5 (was 3.0). Passes when bids dominate by ≥50% (LONG)
            # or asks dominate by ≥50% i.e. ob ≤ 0.667 (SHORT)
            ob = get_ob(symbol)
            is_long  = MODE == "LONG"  and ob >= OB_IMBALANCE_MIN
            is_short = MODE == "SHORT" and ob <= (1/OB_IMBALANCE_MIN)
            if not is_long and not is_short:
                if VERBOSE: print(f"  [{symbol}] ❌ G1:OB {ob:.2f} (need {'≥' if MODE=='LONG' else '≤'}{OB_IMBALANCE_MIN if MODE=='LONG' else 1/OB_IMBALANCE_MIN:.3f})")
                return None
            direction = "LONG" if is_long else "SHORT"
            print(f"  [{symbol}] ✅ G1:OB {ob:.2f} → {direction}")

            # ── News blackout gate ────────────────────────────────────
            blocked, news_reason = is_news_blackout()
            if blocked:
                print(f"  [{symbol}] ❌ News blackout: {news_reason}")
                return None

            # ── HTF Reversal Bias gate ────────────────────────────────
            # Hunting REVERSALS: short into strength, long into weakness.
            # SHORT needs BULLISH HTF (overbought trend to fade)
            # LONG  needs BEARISH HTF (oversold trend to fade)
            # Both need price extended ≥1.5% from 1h EMA20
            # RSI confirms exhaustion before we fade
            htf      = get_htf_bias()
            bias     = htf["bias"]
            extended = htf["extended"]
            rsi      = htf["rsi"]

            if bias == "NEUTRAL":
                print(f"  [{symbol}] ❌ HTF neutral — no clear trend to fade")
                return None
            if direction == "SHORT" and bias != "BULLISH":
                print(f"  [{symbol}] ❌ HTF {bias} — need BULLISH bias to short (reversal)")
                return None
            if direction == "LONG" and bias != "BEARISH":
                print(f"  [{symbol}] ❌ HTF {bias} — need BEARISH bias to long (reversal)")
                return None
            if not extended:
                dist = abs(htf["price"] - htf["ema20"]) / htf["ema20"] * 100
                print(f"  [{symbol}] ❌ Not extended ({dist:.2f}% from EMA20, need ≥1.5%)")
                return None
            if direction == "SHORT" and rsi < 55:
                print(f"  [{symbol}] ❌ RSI {rsi} — need >55 for SHORT reversal")
                return None
            if direction == "LONG" and rsi > 45:
                print(f"  [{symbol}] ❌ RSI {rsi} — need <45 for LONG reversal")
                return None
            print(f"  [{symbol}] ✅ HTF: {bias} | Extended | RSI {rsi:.0f} → reversal setup")

            # BTC macro regime — logged for context only
            regime = get_btc_regime()
            if VERBOSE:
                print(f"  [{symbol}] ℹ️  Macro regime: {regime}")

            # Gate 2: Large trades (count ≥ 1 trade of ≥ $5k in last 5 min)
            lt   = get_large_trades(symbol)
            lt_n = lt["buy_count"] if direction=="LONG" else lt["sell_count"]
            lt_v = lt["buy_vol"]   if direction=="LONG" else lt["sell_vol"]
            if lt_n < LARGE_TRADE_COUNT:
                print(f"  [{symbol}] ❌ G2:LT {lt_n} trades (buy={lt['buy_count']} sell={lt['sell_count']}, need {LARGE_TRADE_COUNT})")
                return None
            print(f"  [{symbol}] ✅ G2:LT {lt_n} trades ${lt_v:,.0f}")

            # Gate 3: Funding
            funding = get_funding(symbol)
            if direction=="LONG"  and funding > FUNDING_MAX_LONG:
                print(f"  [{symbol}] ❌ G3:Funding {funding:.5f} > {FUNDING_MAX_LONG}")
                return None
            if direction=="SHORT" and funding < FUNDING_MIN_SHORT:
                print(f"  [{symbol}] ❌ G3:Funding {funding:.5f} < {FUNDING_MIN_SHORT}")
                return None
            print(f"  [{symbol}] ✅ G3:Funding {funding:.5f}")

            # Gate 4: OI change
            # NOTE: Bitget ticker doesn't reliably return OI fields via ccxt,
            # so this always returns 0.0 (the fallback). Gate is bypassed for
            # now — logged for visibility but never blocks a signal.
            # TODO: implement via direct Bitget REST /api/v2/mix/market/open-interest
            oi = get_oi_change(symbol)
            print(f"  [{symbol}] ⏭ G4:OI {oi:.4f} (bypassed — exchange data unavailable)")

            # Gate 5: VWAP proximity
            vwap  = get_vwap(symbol)
            price = vwap
            try:
                tick  = _ex.fetch_ticker(_sym(symbol))
                price = float(tick.get("last", vwap) or vwap)
            except: pass
            vwap_dist = abs(price - vwap) / vwap if vwap > 0 else 0.0
            if vwap_dist > VWAP_DISTANCE_MAX:
                print(f"  [{symbol}] ❌ G5:VWAP dist {vwap_dist:.4f} > {VWAP_DISTANCE_MAX}")
                return None
            print(f"  [{symbol}] ✅ G5:VWAP dist {vwap_dist:.4f}")

            # BTC dominance
            dom = get_btc_dom()
            if direction=="LONG"  and dom >  0.5:
                print(f"  [{symbol}] ❌ BTC dom {dom:.3f} too high for LONG")
                return None
            if direction=="SHORT" and dom < -0.5:
                print(f"  [{symbol}] ❌ BTC dom {dom:.3f} too low for SHORT")
                return None

            # ML gate
            # BYPASSED: OHLCV model expects 20 OHLCV features; we're passing 6 orderflow
            # features, so 14 inputs are always 0.0 → every coin scores identically (~0.037).
            # The model is feature-blind until it retrains on live orderflow data (needs 100
            # completed trades). G1+G2+G3 are sufficient signal quality gates for now.
            features = {"ob_ratio": ob, "large_trades": lt_n, "funding": funding,
                        "oi_change": oi, "btc_dom_mom": dom, "vwap_dist": vwap_dist}
            prob = ml_score(direction, features)
            ml_n = count_completed()
            if ml_n >= ML_MIN_SAMPLES and (_long_model or _short_model):
                # Only enforce ML gate once model has retrained on real orderflow data
                ml_threshold = 0.55
                if prob < ml_threshold:
                    print(f"  [{symbol}] ❌ G6:ML prob {prob:.3f} < {ml_threshold}")
                    return None
                print(f"  [{symbol}] ✅ G6:ML {prob:.3f} — ALL GATES PASSED 🔥")
            else:
                print(f"  [{symbol}] ⏭ G6:ML {prob:.3f} (bypassed — model warming {ml_n}/{ML_MIN_SAMPLES}) — ALL GATES PASSED 🔥")

            # Log signal — compute sl/tp FIRST so they're written atomically
            sl = price*(1-SL_PCT) if direction=="LONG" else price*(1+SL_PCT)
            tp = price*(1+TP_PCT) if direction=="LONG" else price*(1-TP_PCT)
            db_row = {"ts": datetime.now(timezone.utc).isoformat(),
                      "symbol": symbol, "direction": direction,
                      "entry": price, "sl": sl, "tp": tp,
                      **features, "ml_prob": prob,
                      "outcome": None, "pnl_pct": None, "hold_min": None}
            log_signal(db_row)

            return {"symbol": symbol, "direction": direction,
                    "entry": price, "sl": sl, "tp": tp,
                    "ob_ratio": round(ob,2), "large_trades": lt_n,
                    "funding": round(funding,5), "ml_prob": round(prob,3)}
        except Exception as e:
            print(f"  [{symbol}] check error: {e}")
            return None

    def _fire(self, sig):
        self.cooldowns[sig["symbol"]] = time.time()
        self._write_active(sig["symbol"], sig["direction"])
        e = "📈" if sig["direction"]=="LONG" else "📉"
        tg(f"{e} <b>ORDERFLOW {sig['direction']} — {sig['symbol']}</b>\n\n"
           f"Entry  <b>${sig['entry']:.6g}</b>\n"
           f"🛑 SL   ${sig['sl']:.6g}\n"
           f"🎯 TP   ${sig['tp']:.6g}\n\n"
           f"OB: {sig['ob_ratio']}x | LT: {sig['large_trades']} | "
           f"ML: {sig['ml_prob']*100:.0f}%")
        print(f"  🔥 {sig['direction']} {sig['symbol']} OB={sig['ob_ratio']} ML={sig['ml_prob']:.2f}")
        if self.executor:
            try:
                self.executor.on_signal(Signal(
                    symbol=sig["symbol"].replace("USDT","/USDT"),
                    direction=sig["direction"], entry=sig["entry"],
                    sl=sig["sl"], tp1=sig["entry"]*(1.008 if sig["direction"]=="LONG" else 0.992),
                    tp2=sig["tp"], tp3=sig["tp"], atr=sig["entry"]*0.008,
                    score=8.0+sig["ml_prob"]*2, rr=TP_PCT/SL_PCT,
                    reasons=[f"OB {sig['ob_ratio']}x", f"ML {sig['ml_prob']:.2f}"],
                ))
            except Exception as e:
                print(f"  Executor err: {e}")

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
            sigs  = conn.execute("SELECT COUNT(*) FROM signals WHERE ts LIKE ?",
                                 (f"{today}%",)).fetchone()[0]
            conn.close()
            n,w,l,avg = row[0] or 0, row[1] or 0, row[2] or 0, row[3] or 0
            at,aw,ap  = all_t[0] or 0, all_t[1] or 0, all_t[2] or 0
            bal = "?"
            try:
                if self.executor: bal = f"${self.executor.client.get_balance():.2f}"
            except: pass
            e = "📈" if MODE=="LONG" else "📉"
            tg(f"{e} <b>Daily Summary [{MODE}] — {today}</b>\n\n"
               f"💰 Wallet: <b>{bal} USDT</b>\n\n"
               f"Today: {sigs} signals | {n} trades | {w}W/{l}L | "
               f"avg {avg*100:+.2f}%\n"
               f"All time: {at} trades | {aw}W | total {ap*100:+.2f}%\n\n"
               f"ML: {count_completed()}/{ML_MIN_SAMPLES} trades | "
               f"Regime: {get_btc_regime()}")
        except Exception as e:
            print(f"  [Summary err] {e}")

    def run(self):
        print(f"\n{'='*55}")
        print(f"  ORDERFLOW SCANNER [{MODE} BOT]")
        print(f"  Coins: {len(COINS)} | SL: {SL_PCT*100:.1f}% | TP: {TP_PCT*100:.1f}%")
        print(f"  OB threshold: {OB_IMBALANCE_MIN} | LT: ${LARGE_TRADE_USD:,} x{LARGE_TRADE_COUNT}")
        print(f"  DB: {DB_PATH}")
        print(f"{'='*55}\n")

        # Startup connectivity test
        print("  Testing ccxt connectivity...")
        try:
            ob = get_ob("BTCUSDT")
            print(f"  ✅ OB working: BTC ratio = {ob:.3f}")
        except Exception as e:
            print(f"  ⚠️  OB failed: {e}")
        try:
            fr = get_funding("BTCUSDT")
            print(f"  ✅ Funding working: {fr:.6f}")
        except Exception as e:
            print(f"  ⚠️  Funding failed: {e}")
        print("  Connectivity test done\n")

        # Start outcome tracker thread (feeds the ML warmup counter)
        threading.Thread(target=self._track_outcomes, daemon=True).start()

        # Wallet balance
        bal = "unknown"
        try:
            if self.executor:
                b = self.executor.client.get_balance()
                if b: bal = f"${b:.2f} USDT"
        except: pass

        e = "📈" if MODE=="LONG" else "📉"
        tg(f"{e} <b>OrderFlow {MODE} Bot LIVE v2.1</b>\n\n"
           f"💰 Wallet: <b>{bal}</b>\n"
           f"Coins: {len(COINS)} | SL: {SL_PCT*100:.1f}% | TP: {TP_PCT*100:.1f}%\n"
           f"OB: {OB_IMBALANCE_MIN}x | LT: ${LARGE_TRADE_USD:,} x{LARGE_TRADE_COUNT}\n"
           f"ML: {'Active' if _long_model or _short_model else 'No models'}")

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
                        threading.Thread(
                            target=retrain_ml,
                            args=(DB_PATH, MODELS_DIR, MODE),
                            daemon=True
                        ).start()

                # Scan
                found = 0
                for sym in COINS:
                    if self._cool(sym): continue
                    sig = self.check(sym)
                    if sig:
                        self._fire(sig)
                        found += 1
                    time.sleep(0.3)

                if self.cycle % 10 == 0:
                    ml_n = count_completed()
                    ml_s = f"Active ({ml_n})" if (_long_model and ml_n >= ML_MIN_SAMPLES) \
                           else f"Warming ({ml_n}/{ML_MIN_SAMPLES})"
                    print(f"[Cycle #{self.cycle}] Signals: {found} | ML: {ml_s}")

                time.sleep(10)

            except KeyboardInterrupt:
                print("\nStopped.")
                tg("🛑 Scanner stopped.")
                break
            except Exception as e:
                import traceback
                print(f"[ERROR] {e}")
                print(traceback.format_exc())
                time.sleep(15)

if __name__ == "__main__":
    Scanner().run()
