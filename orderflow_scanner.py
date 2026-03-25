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
    """
    Returns 'BULL' or 'BEAR' based on BTC vs 200-day MA.
    Uses Binance daily klines (reliable, fast).
    Cached for 4 hours.
    """
    global _btc_regime_cache
    if time.time() - _btc_regime_cache["ts"] < 14400:  # 4h cache
        return _btc_regime_cache["regime"]
    try:
        url = "https://api.bitget.com/api/v2/mix/market/candles"
        r = requests.get(url, params={
            "symbol": "BTCUSDT", "productType": "USDT-FUTURES",
            "granularity": "1D", "limit": "201"
        }, timeout=8)
        r.raise_for_status()
        resp = r.json()
        klines = resp.get("data", resp) if isinstance(resp, dict) else resp
        if isinstance(klines, list) and len(klines) >= 200:
            closes = [float(k[4]) for k in klines]
            ma200  = sum(closes[-200:]) / 200
            price  = closes[-1]
            regime = "BULL" if price > ma200 else "BEAR"
            _btc_regime_cache = {"regime": regime, "ts": time.time()}
            print(f"  [Regime] BTC ${price:,.0f} vs MA200 ${ma200:,.0f} → {regime}")
            return regime
    except Exception as e:
        print(f"  [Regime] Error: {e} — using cached: {_btc_regime_cache['regime']}")
    return _btc_regime_cache["regime"]

# ── Standalone Telegram ──────────────────────────────────────────
def tg(msg: str) -> None:
    token   = os.getenv("TELEGRAM_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print(f"[TG] {msg[:120]}")
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": msg,
                  "parse_mode": "HTML", "disable_web_page_preview": True},
            timeout=10
        )
    except Exception as e:
        print(f"[TG error] {e}")

# ── ML Model Integration ─────────────────────────────────────────
_long_model  = None
_short_model = None
_long_meta   = {}
_short_meta  = {}

# Orderflow features — what the LIVE retrained model uses
ORDERFLOW_FEATURES = ["ob_ratio","large_trades","funding",
                      "oi_change","btc_dom_mom","vwap_dist"]

# OHLCV features — what the pre-trained historical model uses
OHLCV_FEATURES = [
    "rsi","rsi_slope","rsi_extreme","atr_ratio",
    "vol_ratio","vol_spike","vol_accel",
    "dist_ema20","dist_ema200","vwap_dist",
    "body_ratio","lower_wick_ratio","upper_wick_ratio","is_green",
    "consec_bars","funding_proxy",
    "hour","is_ny","is_asia","is_london",
]

def _load_ml_models():
    """Load pre-trained reversal prediction models if available."""
    global _long_model, _short_model
    try:
        import pickle
        import os as _os
        base = _os.path.dirname(_os.path.abspath(__file__))

        # Search all possible locations in priority order
        search_dirs = [
            MODELS_DIR,                           # /app/data/models (volume)
            _os.path.join(base, "models"),         # /app/models (repo)
            "/app/models",                        # Railway absolute path
            "/app/data/models",                   # Volume absolute path
            _os.path.join(_os.getcwd(), "models"),  # Working directory
        ]

        def find_model(filename):
            for d in search_dirs:
                p = _os.path.join(d, filename)
                if _os.path.exists(p):
                    print(f"  Found {filename} at: {p}")
                    return p
            print(f"  {filename} not found. Searched:")
            for d in search_dirs:
                print(f"    {_os.path.join(d, filename)}")
            return None

        long_path  = find_model("long_model.pkl")
        short_path = find_model("short_model.pkl")
        if _os.path.exists(long_path):
            with open(long_path, "rb") as f:
                data = pickle.load(f)
            global _long_model, _long_meta
            _long_model = data["model"]
            _long_meta  = data.get("meta", {})
            n = _long_meta.get("n_samples", "?")
            auc = _long_meta.get("auc", 0)
            feats = _long_meta.get("features", OHLCV_FEATURES)
            ftype = "orderflow" if feats == ORDERFLOW_FEATURES else "OHLCV"
            print(f"✅ Long ML model loaded ({n:,} samples, AUC={auc:.3f}, features={ftype})")

        if _os.path.exists(short_path):
            with open(short_path, "rb") as f:
                data = pickle.load(f)
            global _short_model, _short_meta
            _short_model = data["model"]
            _short_meta  = data.get("meta", {})
            n = _short_meta.get("n_samples", "?")
            auc = _short_meta.get("auc", 0)
            feats = _short_meta.get("features", OHLCV_FEATURES)
            ftype = "orderflow" if feats == ORDERFLOW_FEATURES else "OHLCV"
            print(f"✅ Short ML model loaded ({n:,} samples, AUC={auc:.3f}, features={ftype})")
        # Also check for live retrained models (take priority)
        for mode, path_key in [("LONG", "long"), ("SHORT", "short")]:
            live_path = _os.path.join(MODELS_DIR, f"live_{path_key}_model.pkl")
            if _os.path.exists(live_path):
                with open(live_path, "rb") as f:
                    data = pickle.load(f)
                    if mode == "LONG":  _long_model  = data["model"]
                    else:               _short_model = data["model"]
                meta = data.get("meta", {})
                print(f"✅ Live {mode} model loaded "
                      f"(trades={meta.get('n_trades','?')}, "
                      f"AUC={meta.get('auc',0):.3f})")

        if not _long_model and not _short_model:
            print("⚠️  No ML models found in volume or repo")
            print("   Attempting to train from scratch on Railway...")
            try:
                import subprocess, sys, os
                trainer = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "ml_trainer.py")
                if _os.path.exists(trainer):
                    print("   Starting ml_trainer.py in background (takes ~25min)...")
                    subprocess.Popen([sys.executable, trainer],
                                     env={**_os.environ, "MODELS_DIR": MODELS_DIR})
                    print("   Training started — bot runs without ML filter until complete")
                    tg("🧠 <b>ML Training Started</b>\n"
                       "No pre-trained models found.\n"
                       "Training from scratch on Railway (~25min).\n"
                       "Bot scanning without ML filter until complete.")
            except Exception as e:
                print(f"   Could not start trainer: {e}")
    except Exception as e:
        print(f"⚠️  ML load error: {e}")

def _ml_score(direction: str, features: dict) -> float:
    """
    Score a signal using the ML model.
    Auto-detects whether this is a live (orderflow) or historical (OHLCV) model
    based on the feature set stored in model metadata.
    Returns probability 0-1. Above 0.55 = execute.
    Returns 0.5 if no model loaded (neutral).
    """
    model = _long_model if direction == "LONG" else _short_model
    meta  = _long_meta  if direction == "LONG" else _short_meta
    if model is None:
        return 0.5

    try:
        import numpy as np

        # Auto-detect feature set from model metadata
        # Live retrained models store their feature list in meta
        stored_features = meta.get("features", None)

        if stored_features and stored_features == ORDERFLOW_FEATURES:
            # LIVE model — trained on real orderflow outcomes
            feat_order = ORDERFLOW_FEATURES
        elif stored_features:
            # Whatever features the model was trained on
            feat_order = stored_features
        else:
            # Pre-trained historical model — uses OHLCV features
            feat_order = OHLCV_FEATURES

        X = np.array([[features.get(f, 0.0) for f in feat_order]], dtype=np.float32)
        prob = float(model.predict_proba(X)[0][1])
        return prob

    except Exception as e:
        print(f"  [ML score error] {e}")
        return 0.5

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
    Fetch order book from Bitget futures API (same exchange we trade on).
    Ratio > 3.0 = strong buy pressure
    Ratio < 0.33 = strong sell pressure
    """
    try:
        # Use Bitget futures API - same exchange as our execution
        # This ensures OB data matches actual trading conditions
        url = "https://api.bitget.com/api/v2/mix/market/books"
        r = requests.get(url, params={
            "symbol": symbol,
            "productType": "USDT-FUTURES",
            "limit": "20"
        }, timeout=5)
        data = r.json()
        book = data.get("data", {})
        bids = book.get("bids", [])
        asks = book.get("asks", [])
        if not bids or not asks:
            print(f"  [OB] {symbol} empty book — raw: {str(data)[:100]}")
            return 1.0
        bid_vol = sum(float(b[0]) * float(b[1]) for b in bids)
        ask_vol = sum(float(a[0]) * float(a[1]) for a in asks)
        if ask_vol <= 0: return 1.0
        return round(bid_vol / ask_vol, 3)
    except Exception as e:
        print(f"  [OB error] {symbol}: {e}")
        return 1.0

def get_large_trades(symbol: str, min_usd: float = 50_000, minutes: int = 5) -> dict:
    """
    Fetch recent fills from Bitget futures and count large orders.
    Returns: {buy_count, sell_count, buy_vol, sell_vol}
    """
    try:
        url = "https://api.bitget.com/api/v2/mix/market/fills"
        r = requests.get(url, params={
            "symbol": symbol,
            "productType": "USDT-FUTURES",
            "limit": "500"
        }, timeout=5)
        data = r.json()
        trades = data.get("data", [])
        cutoff = time.time() * 1000 - minutes * 60 * 1000
        buy_c=0; sell_c=0; buy_v=0.0; sell_v=0.0
        for t in trades:
            ts = float(t.get("ts", 0))
            if ts < cutoff: continue
            price = float(t.get("price", 0))
            size  = float(t.get("size", 0))
            usd_val = price * size
            if usd_val < min_usd: continue
            side = t.get("side", "").upper()
            if side == "BUY":
                buy_c += 1; buy_v += usd_val
            elif side == "SELL":
                sell_c += 1; sell_v += usd_val
        return {"buy_count":buy_c,"sell_count":sell_c,
                "buy_vol":buy_v,"sell_vol":sell_v}
    except Exception as e:
        print(f"  [trades error] {symbol}: {e}")
        return {"buy_count":0,"sell_count":0,"buy_vol":0,"sell_vol":0}

def get_funding_rate(symbol: str) -> float:
    """Real Binance futures funding rate."""
    try:
        url = "https://fapi.binance.com/fapi/v1/premiumIndex"
        r = requests.get(url, params={"symbol": symbol}, timeout=3)
        return float(r.json().get("lastFundingRate", 0))
    except:
        return 0.0

def get_oi_change(symbol: str) -> float:
    """
    Open Interest change over last 1h from Binance futures.
    Positive = OI growing (new money entering)
    Negative = OI shrinking (positions closing/liquidating)
    """
    try:
        url = "https://fapi.binance.com/futures/data/openInterestHist"
        r = requests.get(url, params={
            "symbol": symbol, "period": "1h", "limit": 2
        }, timeout=3)
        data = r.json()
        if len(data) < 2: return 0.0
        oi_now  = float(data[-1]["sumOpenInterest"])
        oi_prev = float(data[-2]["sumOpenInterest"])
        if oi_prev <= 0: return 0.0
        return round((oi_now - oi_prev) / oi_prev, 4)
    except:
        return 0.0

def get_btc_dominance_momentum() -> float:
    """BTC vs ETH 24h performance delta — proxy for dominance momentum."""
    try:
        url = "https://api.bitget.com/api/v2/mix/market/ticker"
        btc = requests.get(url, params={"symbol":"BTCUSDT","productType":"USDT-FUTURES"}, timeout=3).json()
        eth = requests.get(url, params={"symbol":"ETHUSDT","productType":"USDT-FUTURES"}, timeout=3).json()
        btc_chg = float(btc["data"][0].get("change24h", 0))
        eth_chg = float(eth["data"][0].get("change24h", 0))
        return round(btc_chg - eth_chg, 3)
    except:
        return 0.0

def get_vwap(symbol: str) -> float:
    """VWAP from last 24h using Bitget futures candles."""
    try:
        url = "https://api.bitget.com/api/v2/mix/market/candles"
        r = requests.get(url, params={
            "symbol": symbol,
            "productType": "USDT-FUTURES",
            "granularity": "5m",
            "limit": "288"
        }, timeout=5)
        data = r.json()
        klines = data.get("data", [])
        if not klines: return 0.0
        tp_vol = sum(
            ((float(k[2])+float(k[3])+float(k[4]))/3) * float(k[5])
            for k in klines
        )
        vol = sum(float(k[5]) for k in klines)
        return tp_vol / vol if vol > 0 else 0.0
    except Exception as e:
        print(f"  [VWAP error] {symbol}: {e}")
        return 0.0

# ══════════════════════════════════════════════════════════════════
#  ML ENGINE — trains on logged outcomes, updates thresholds
# ══════════════════════════════════════════════════════════════════
class MLEngine:
    def __init__(self):
        self.model       = None
        self.thresholds  = {
            "ob_imbalance": OB_IMBALANCE_MIN,
            "large_trades": LARGE_TRADE_COUNT,
            "ml_prob_min":  0.50,
        }
        self.last_train  = 0
        self.n_trades    = 0

    def should_retrain(self) -> bool:
        return (time.time() - self.last_train > ML_RETRAIN_EVERY and
                self._count_completed() >= ML_MIN_SAMPLES)

    def _count_completed(self) -> int:
        try:
            conn = sqlite3.connect(DB_PATH)
            n = conn.execute(
                "SELECT COUNT(*) FROM signals WHERE outcome IS NOT NULL"
            ).fetchone()[0]
            conn.close()
            return n
        except: return 0

    def _load_training_data(self):
        try:
            import pandas as pd
            conn = sqlite3.connect(DB_PATH)
            df = pd.read_sql(
                "SELECT * FROM signals WHERE outcome IS NOT NULL", conn
            )
            conn.close()
            return df
        except: return None

    def train(self):
        """
        Retrain on live logged outcomes.
        After 100+ trades, this REPLACES the pre-trained historical model
        with one that knows the current market regime and current signals.
        Saves to persistent volume so it survives Railway restarts.
        """
        try:
            import pandas as pd
            import numpy as np
            from xgboost import XGBClassifier
            from sklearn.model_selection import cross_val_score
            from sklearn.calibration import CalibratedClassifierCV
            import pickle

            df = self._load_training_data()
            if df is None or len(df) < ML_MIN_SAMPLES:
                remaining = ML_MIN_SAMPLES - self._count_completed()
                print(f"  [ML] Need {remaining} more trades before retraining")
                return

            print(f"  [ML] Retraining on {len(df)} live trades...")

            # Orderflow features — these are what the live bot actually measures
            features = ["ob_ratio","large_trades","funding",
                        "oi_change","btc_dom_mom","vwap_dist"]
            X = df[features].fillna(0).values
            y = (df["outcome"] == "WIN").astype(int).values

            if y.sum() < 10:
                print("  [ML] Not enough wins yet to train meaningfully")
                return

            pos_weight = (y==0).sum() / max((y==1).sum(), 1)
            base_model = XGBClassifier(
                n_estimators=200, max_depth=4, learning_rate=0.05,
                scale_pos_weight=pos_weight,
                use_label_encoder=False, eval_metric="auc",
                random_state=42, n_jobs=-1,
            )

            # Walk-forward CV (respects time order)
            scores = cross_val_score(base_model, X, y, cv=5, scoring="roc_auc")
            auc = scores.mean()
            print(f"  [ML] CV AUC: {auc:.3f} ± {scores.std():.3f}")

            if auc > 0.55:
                # Calibrate probabilities
                calibrated = CalibratedClassifierCV(base_model, cv=5, method="isotonic")
                calibrated.fit(X, y)

                # Only replace live model if meaningfully better
                prev_auc = getattr(self, "_last_auc", 0.0)
                if auc >= prev_auc - 0.02:  # allow slight degradation (noise)
                    self.model = calibrated
                    self._last_auc = auc
                    self.last_train = time.time()

                    # Save to persistent volume
                    model_path = os.path.join(MODELS_DIR, f"live_{MODE.lower()}_model.pkl")
                    with open(model_path, "wb") as f_pkl:
                        pickle.dump({
                            "model": calibrated,
                            "meta": {
                                "trained_at": datetime.now(timezone.utc).isoformat(),
                                "n_trades": len(df),
                                "auc": auc,
                                "features": features,
                                "mode": MODE,
                            }
                        }, f_pkl)

                    # Update global pre-trained model too
                    global _long_model, _short_model
                    if MODE == "LONG":  _long_model  = calibrated
                    else:               _short_model = calibrated

                    # Log to DB
                    conn = sqlite3.connect(DB_PATH)
                    conn.execute(
                        "INSERT INTO ml_params (ts,params,sharpe,win_rate,n_trades) VALUES (?,?,?,?,?)",
                        (datetime.now(timezone.utc).isoformat(),
                         json.dumps({"auc": auc, "n_trades": len(df)}),
                         float(auc), float(y.mean()), len(df))
                    )
                    conn.commit(); conn.close()

                    tg(f"🧠 <b>ML Model Updated [{MODE}]</b>\n"
                       f"Trades: {len(df)} | AUC: {auc:.3f} | WR: {y.mean()*100:.1f}%\n"
                       f"Model saved to persistent storage ✅")
                    print(f"  [ML] ✅ Live model updated and saved. AUC={auc:.3f}")
                else:
                    print(f"  [ML] New AUC {auc:.3f} worse than {prev_auc:.3f} — keeping current")
            else:
                print(f"  [ML] AUC {auc:.3f} < 0.55 — not enough signal yet")

        except ImportError as e:
            print(f"  [ML] Missing package: {e}")
        except Exception as e:
            print(f"  [ML] Training error: {e}")

    def score(self, features: dict) -> float:
        """Return probability this trade is a winner. Default 0.5 if no model."""
        if self.model is None: return 0.5
        try:
            import numpy as np
            X = np.array([[
                features.get("ob_ratio", 1.0),
                features.get("large_trades", 0),
                features.get("funding", 0),
                features.get("oi_change", 0),
                features.get("btc_dom_mom", 50),
                features.get("vwap_dist", 0),
            ]])
            return float(self.model.predict_proba(X)[0][1])
        except:
            return 0.5

# ══════════════════════════════════════════════════════════════════
#  SIGNAL ENGINE
# ══════════════════════════════════════════════════════════════════
@dataclass
class OFSignal:
    symbol:      str
    direction:   str
    entry:       float
    sl:          float
    tp:          float
    ob_ratio:    float
    large_trades:int
    funding:     float
    oi_change:   float
    btc_dom:     float
    vwap_dist:   float
    ml_prob:     float
    db_id:       int = 0

class OrderFlowScanner:
    def __init__(self):
        init_db()
        self.ml          = MLEngine()
        self.cooldowns   = {}
        self.btc_dom_hist= []
        self.cycle       = 0
        self.last_hb     = 0
        self.last_ml     = 0
        self.executor    = None
        self._init_executor()

    def _init_executor(self):
        try:
            from trade_executor import TradeExecutor
            self.executor = TradeExecutor()
            print(f"✅ Executor connected [{MODE} mode]")
        except Exception as e:
            print(f"⚠️  Executor: {e}")

        # Debug: show all files Railway can see
        import glob
        print(f"  [ML] Scanning for model files...")
        for pattern in ["/app/models/*.pkl", "/app/data/models/*.pkl",
                        "models/*.pkl", "/app/*.pkl"]:
            hits = glob.glob(pattern)
            for h in hits:
                sz = os.path.getsize(h)
                print(f"  [ML] Found: {h} ({sz/1024:.0f} KB)")
        print(f"  [ML] MODELS_DIR = {MODELS_DIR}")
        print(f"  [ML] cwd = {os.getcwd()}")

        # Load pre-trained ML models
        _load_ml_models()

    def _is_cooling(self, sym: str) -> bool:
        return time.time() - self.cooldowns.get(sym, 0) < COOLDOWN_S

    def _btc_dom_momentum(self) -> float:
        """Returns change in BTC dominance over last 3 readings."""
        dom = get_btc_dominance_momentum()
        self.btc_dom_hist.append(dom)
        if len(self.btc_dom_hist) > 10:
            self.btc_dom_hist.pop(0)
        if len(self.btc_dom_hist) < 3: return 0.0
        return self.btc_dom_hist[-1] - self.btc_dom_hist[-3]

    def check_coin(self, symbol: str) -> Optional[OFSignal]:
        """Check all orderflow conditions for one coin."""
        try:
            # 1. Order book imbalance
            ob = get_orderbook_imbalance(symbol)
            is_long  = (MODE == "LONG"  and ob >= OB_IMBALANCE_MIN)
            is_short = (MODE == "SHORT" and ob <= (1/OB_IMBALANCE_MIN))
            if not is_long and not is_short:
                if VERBOSE: print(f"  [{symbol}] ❌ OB ratio {ob:.2f} (need {OB_IMBALANCE_MIN}x for LONG / {1/OB_IMBALANCE_MIN:.2f}x for SHORT)")
                return None

            direction = "LONG" if is_long else "SHORT"

            # ── BTC macro regime gate ─────────────────────────────
            # In bear markets (BTC < 200d MA), long bot paper trades only
            btc_regime = get_btc_regime()
            if direction == "LONG" and btc_regime == "BEAR":
                # Paper trade — log signal but don't execute
                print(f"  [REGIME] BEAR market — {symbol} LONG signal logged (paper only)")
                # Still log to DB for ML training but mark as paper
                try:
                    db_data_paper = {
                        "ts": datetime.now(timezone.utc).isoformat(),
                        "symbol": symbol, "direction": f"PAPER_{direction}",
                        "entry": 0, "sl": 0, "tp": 0,
                        "ob_ratio": 0, "large_trades": 0, "funding": 0,
                        "oi_change": 0, "btc_dom_mom": 0, "vwap_dist": 0,
                        "ml_prob": 0, "outcome": None,
                        "pnl_pct": None, "hold_min": None
                    }
                    log_signal(db_data_paper)
                except: pass
                return None  # Don't execute in bear market

            # 2. Large trades confirm direction
            lt = get_large_trades(symbol, LARGE_TRADE_USD, 5)
            lt_count = lt["buy_count"] if direction=="LONG" else lt["sell_count"]
            if lt_count < LARGE_TRADE_COUNT:
                if VERBOSE: print(f"  [{symbol}] ❌ Large trades {lt_count} (need {LARGE_TRADE_COUNT})")
                return None

            # 3. Funding rate not working against us
            funding = get_funding_rate(symbol)
            if direction=="LONG"  and funding > FUNDING_MAX_LONG:
                if VERBOSE: print(f"  [{symbol}] ❌ Funding {funding:.5f} too high for LONG (max {FUNDING_MAX_LONG})")
                return None
            if direction=="SHORT" and funding < FUNDING_MIN_SHORT:
                if VERBOSE: print(f"  [{symbol}] ❌ Funding {funding:.5f} too low for SHORT (min {FUNDING_MIN_SHORT})")
                return None

            # 4. OI change confirms
            oi_chg = get_oi_change(symbol)
            if direction=="LONG"  and oi_chg < OI_CHANGE_LONG:
                if VERBOSE: print(f"  [{symbol}] ❌ OI change {oi_chg:.4f} too low for LONG (need {OI_CHANGE_LONG})")
                return None
            if direction=="SHORT" and oi_chg > OI_CHANGE_SHORT:
                if VERBOSE: print(f"  [{symbol}] ❌ OI change {oi_chg:.4f} too high for SHORT (need {OI_CHANGE_SHORT})")
                return None

            # Gate 6 (CoinGlass) removed — ML model handles this filtering

            # 5. Price near VWAP (not overextended)
            vwap = get_vwap(symbol)
            price = vwap  # approximate — refine with ticker
            try:
                r_tick = requests.get(
                    "https://api.bitget.com/api/v2/mix/market/ticker",
                    params={"symbol": symbol, "productType": "USDT-FUTURES"},
                    timeout=3
                ).json()
                tick_data = r_tick.get("data", [{}])
                if tick_data:
                    price = float(tick_data[0].get("lastPr", price))
            except: pass

            if vwap > 0:
                vwap_dist = abs(price - vwap) / vwap
                if vwap_dist > VWAP_DISTANCE_MAX:
                    if VERBOSE: print(f"  [{symbol}] ❌ VWAP dist {vwap_dist:.4f} too far (max {VWAP_DISTANCE_MAX})")
                    return None
            else:
                vwap_dist = 0.0

            # 6. BTC dominance momentum
            dom_mom = self._btc_dom_momentum()
            # Rising dom = risk-off = bad for altcoin longs
            if direction=="LONG"  and dom_mom >  0.5: return None
            # Falling dom = risk-on = bad for altcoin shorts
            if direction=="SHORT" and dom_mom < -0.5: return None

            # Build feature dict for ML scoring
            features = {
                "ob_ratio":    ob,
                "large_trades":lt_count,
                "funding":     funding,
                "oi_change":   oi_chg,
                "btc_dom_mom": dom_mom,
                "vwap_dist":   vwap_dist,
            }

            # ── Pre-trained ML reversal model scoring ─────────────
            # Compute OHLCV-based features for the ML model
            ml_features = {"vwap_dist": vwap_dist, "funding_proxy": funding,
                           "hour": datetime.now(timezone.utc).hour}
            ml_features["is_ny"]    = 1 if 13 <= ml_features["hour"] < 20 else 0
            ml_features["is_asia"]  = 1 if ml_features["hour"] < 4 else 0
            ml_features["is_london"]= 1 if 7 <= ml_features["hour"] < 12 else 0
            # Fetch quick 1h OHLCV features
            try:
                r1h_resp = requests.get(
                    "https://api.bitget.com/api/v2/mix/market/candles",
                    params={"symbol": symbol, "productType": "USDT-FUTURES",
                            "granularity": "1H", "limit": "30"},
                    timeout=4
                ).json()
                r1h = r1h_resp.get("data", [])
                if r1h and len(r1h) >= 20:
                    closes = [float(k[4]) for k in r1h]
                    highs  = [float(k[2]) for k in r1h]
                    lows   = [float(k[3]) for k in r1h]
                    vols   = [float(k[5]) for k in r1h]
                    import numpy as np
                    c = np.array(closes); h = np.array(highs)
                    l_arr = np.array(lows); v = np.array(vols)
                    # RSI
                    delta = np.diff(c); gain = np.maximum(delta, 0); loss = np.maximum(-delta, 0)
                    avg_g = np.mean(gain[-14:]); avg_l = np.mean(loss[-14:])
                    rsi_v = 100 - 100/(1+avg_g/max(avg_l,1e-10))
                    ml_features["rsi"]       = rsi_v
                    ml_features["rsi_slope"] = rsi_v - (100 - 100/(1+np.mean(gain[-17:-3])/max(np.mean(loss[-17:-3]),1e-10)))
                    ml_features["rsi_extreme"]= 1 if rsi_v < 30 or rsi_v > 70 else 0
                    # ATR ratio
                    tr = np.maximum(h[1:]-l_arr[1:], np.maximum(abs(h[1:]-c[:-1]), abs(l_arr[1:]-c[:-1])))
                    atr_now = np.mean(tr[-14:]); atr_ma = np.mean(tr[-28:])
                    ml_features["atr_ratio"] = atr_now / max(atr_ma, 1e-10)
                    # Volume
                    vol_ma = np.mean(v[-20:])
                    ml_features["vol_ratio"] = v[-1] / max(vol_ma, 1e-10)
                    ml_features["vol_spike"]  = 1 if ml_features["vol_ratio"] > 2 else 0
                    ml_features["vol_accel"]  = ml_features["vol_ratio"] / max(np.mean(v[-8:])/max(vol_ma,1e-10), 1e-10)
                    # EMA distances
                    ema20 = float(sum(c[-i] * (1-2/21)**i for i in range(20)) / sum((1-2/21)**i for i in range(20)))
                    ml_features["dist_ema20"]  = (c[-1] - ema20) / max(ema20, 1e-10)
                    ml_features["dist_ema200"] = ml_features["dist_ema20"] * 0.3  # proxy
                    # Candle structure
                    body = abs(closes[-1] - float(r1h[-1][1]))
                    rng  = highs[-1] - lows[-1]
                    ml_features["body_ratio"]       = body / max(rng, 1e-10)
                    ml_features["lower_wick_ratio"] = (min(closes[-1], float(r1h[-1][1])) - lows[-1]) / max(rng, 1e-10)
                    ml_features["upper_wick_ratio"] = (highs[-1] - max(closes[-1], float(r1h[-1][1]))) / max(rng, 1e-10)
                    ml_features["is_green"]  = 1 if closes[-1] > float(r1h[-1][1]) else 0
                    ml_features["consec_bars"]= sum(1 for i in range(1,6) if (closes[-i]-closes[-i-1])*(closes[-1]-closes[-2]) > 0)
            except: pass

            ml_prob = _ml_score(direction, ml_features)

            # ML gate: skip if below 55% (with model loaded)
            # Without model: ml_prob = 0.5, gate passes
            if ml_prob < 0.55 and (_long_model is not None or _short_model is not None):
                if VERBOSE: print(f"  [{symbol}] ❌ ML prob {ml_prob:.3f} below 0.55")
                return None

            # Legacy ML engine score (SQLite-based, trains on live outcomes)
            if ml_prob < self.ml.thresholds["ml_prob_min"] and self.ml.model is not None:
                return None

            # Compute SL/TP
            if direction == "LONG":
                sl = price * (1 - SL_PCT)
                tp = price * (1 + TP_PCT)
            else:
                sl = price * (1 + SL_PCT)
                tp = price * (1 - TP_PCT)

            # Log signal to DB
            db_data = {
                "ts": datetime.now(timezone.utc).isoformat(),
                "symbol": symbol, "direction": direction,
                "entry": price, "sl": sl, "tp": tp,
                **features, "ml_prob": ml_prob,
                "outcome": None, "pnl_pct": None, "hold_min": None
            }
            log_signal(db_data)

            # Get DB id for outcome tracking
            conn = sqlite3.connect(DB_PATH)
            db_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
            conn.close()

            return OFSignal(
                symbol=symbol, direction=direction,
                entry=price, sl=sl, tp=tp,
                ob_ratio=round(ob,2), large_trades=lt_count,
                funding=round(funding,5), oi_change=round(oi_chg,4),
                btc_dom=round(dom_mom,3), vwap_dist=round(vwap_dist,4),
                ml_prob=round(ml_prob,3), db_id=db_id,
            )

        except Exception as e:
            print(f"  [{symbol}] check error: {e}")
            return None

    def _format_signal_msg(self, sig: OFSignal) -> str:
        # Show pre-trained ML score if available, else live ML
        if _long_model is not None or _short_model is not None:
            ml_str = f"ML reversal: {sig.ml_prob*100:.0f}%"
        elif self.ml.model:
            ml_str = f"ML live: {sig.ml_prob*100:.0f}%"
        else:
            ml_str = f"ML: warming up ({self.ml._count_completed()}/{ML_MIN_SAMPLES} trades)" 
        direction_emoji = "📈" if sig.direction == "LONG" else "📉"
        return (
            f"{direction_emoji} <b>ORDERFLOW {sig.direction} — {sig.symbol.replace('USDT','/USDT')}</b>\n\n"
            f"Entry  <b>${sig.entry:.6g}</b>\n"
            f"🛑 SL   ${sig.sl:.6g}  (-{SL_PCT*100:.1f}%)\n"
            f"🎯 TP   ${sig.tp:.6g}  (+{TP_PCT*100:.1f}%)\n\n"
            f"📊 OB ratio:     {sig.ob_ratio:.1f}×\n"
            f"💰 Large trades: {sig.large_trades} in 5min\n"
            f"🔄 Funding:      {sig.funding*100:.4f}%\n"
            f"📈 OI change:    {sig.oi_change*100:+.2f}%\n"
            f"🧠 {ml_str}\n\n"
            f"<i>Orderflow confirmed — smart money entering</i>"
        )

    def _execute(self, sig: OFSignal):
        """Send alert and execute trade."""
        self.cooldowns[sig.symbol] = time.time()

        tg(self._format_signal_msg(sig))

        print(f"  🔥 {sig.direction} {sig.symbol} | "
              f"OB={sig.ob_ratio:.1f}x | "
              f"LT={sig.large_trades} | "
              f"Funding={sig.funding*100:.4f}% | "
              f"OI={sig.oi_change*100:+.2f}% | "
              f"ML={sig.ml_prob*100:.0f}%")

        if self.executor:
            try:
                try:
                    from trade_executor import Signal as ExSig
                except ImportError:
                    ExSig = Signal  # use local fallback
                ex_sig = ExSig(
                    symbol    = sig.symbol.replace("USDT", "/USDT"),
                    direction = sig.direction,
                    entry     = sig.entry,
                    sl        = sig.sl,
                    tp1       = sig.entry * (1.008 if sig.direction=="LONG" else 0.992),
                    tp2       = sig.tp,
                    tp3       = sig.tp,
                    rr        = TP_PCT / SL_PCT,
                    score     = 8.0 + sig.ml_prob * 2,
                    atr       = sig.entry * 0.008,
                    regime    = "TRENDING",
                    reasons   = [f"OB {sig.ob_ratio:.1f}x",
                                  f"LT {sig.large_trades}",
                                  f"ML {sig.ml_prob:.2f}"],
                )
                self.executor.on_signal(ex_sig)
            except Exception as e:
                print(f"  Executor error: {e}")

    def _daily_summary(self):
        """Send a daily summary at midnight UTC."""
        try:
            conn = sqlite3.connect(DB_PATH)

            # Signals fired today
            today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            signals_today = conn.execute(
                "SELECT COUNT(*) FROM signals WHERE ts LIKE ?", (f"{today}%",)
            ).fetchone()[0]

            # Trades executed (non-paper)
            trades_today = conn.execute(
                """SELECT COUNT(*), 
                   SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END),
                   SUM(CASE WHEN outcome='LOSS' THEN 1 ELSE 0 END),
                   AVG(pnl_pct)
                   FROM signals 
                   WHERE ts LIKE ? AND outcome IS NOT NULL
                   AND direction NOT LIKE 'PAPER%'""",
                (f"{today}%",)
            ).fetchone()
            n_trades = trades_today[0] or 0
            n_wins   = trades_today[1] or 0
            n_loss   = trades_today[2] or 0
            avg_pnl  = trades_today[3] or 0

            # All-time stats
            all_time = conn.execute(
                """SELECT COUNT(*),
                   SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END),
                   SUM(pnl_pct)
                   FROM signals WHERE outcome IS NOT NULL
                   AND direction NOT LIKE 'PAPER%'"""
            ).fetchone()
            total_trades = all_time[0] or 0
            total_wins   = all_time[1] or 0
            total_pnl    = all_time[2] or 0
            conn.close()

            # Current wallet balance
            balance_str = "?"
            try:
                if self.executor and hasattr(self.executor, 'client'):
                    bal = self.executor.client.get_balance()
                    if bal: balance_str = f"${bal:.2f}"
            except: pass

            wr_today = f"{n_wins/n_trades*100:.0f}%" if n_trades > 0 else "—"
            wr_all   = f"{total_wins/total_trades*100:.0f}%" if total_trades > 0 else "—"

            # ML status
            ml_trades = self.ml._count_completed()
            ml_status = (f"Active ✅ ({ml_trades} trades trained)"
                         if self.ml.model else
                         f"Warming up ({ml_trades}/{ML_MIN_SAMPLES})")

            emoji = "P" if MODE == "LONG" else "Q"
            e1 = "\U0001f4c8" if MODE == "LONG" else "\U0001f4c9"
            lines = [
                f"{e1} <b>Daily Summary [{MODE}] — {today}</b>",
                "",
                f"\U0001f4b0 Wallet: <b>{balance_str} USDT</b>",
                "",
                "<b>Today:</b>",
                f"  Signals scanned: {signals_today}",
                f"  Trades executed: {n_trades}",
                f"  Wins / Losses:   {n_wins} / {n_loss}",
                f"  Win rate:        {wr_today}",
                f"  Avg P&L:         {avg_pnl*100:+.2f}%",
                "",
                "<b>All time:</b>",
                f"  Total trades:    {total_trades}",
                f"  Win rate:        {wr_all}",
                f"  Total P&L:       {total_pnl*100:+.2f}%",
                "",
                f"<b>ML Engine:</b> {ml_status}",
                f"<b>BTC Regime:</b> {get_btc_regime()}",
            ]
            tg("\n".join(lines))
        except Exception as e:
            print(f"  [Summary error] {e}")

    def run(self):
        print(f"\n{'='*60}")
        print(f"  ORDERFLOW MOMENTUM SCANNER [{MODE} BOT]")
        print(f"  Edge: Real-time orderbook + large trades + OI + funding")
        print(f"  Coins: {len(COINS)} | SL: {SL_PCT*100:.1f}% | TP: {TP_PCT*100:.1f}%")
        print(f"  ML: Trains every 4h on logged outcomes")
        print(f"  DB: {DB_PATH}")
        print(f"{'='*60}\n")

        # Fetch wallet balance for startup message
        balance_str = "unknown"
        try:
            if self.executor and hasattr(self.executor, 'client'):
                bal = self.executor.client.get_balance()
                if bal and bal > 0:
                    balance_str = f"${bal:.2f} USDT"
        except Exception as e:
            print(f"  [balance] {e}")

        emoji = "📈" if MODE == "LONG" else "📉"
        tg(
            f"{emoji} <b>OrderFlow {MODE} Bot LIVE</b>\n\n"
            f"💰 Wallet: <b>{balance_str}</b>\n\n"
            f"Edge: Orderbook imbalance + large trades + OI + funding\n"
            f"Coins: {len(COINS)} monitored continuously\n"
            f"ML: Activates after {ML_MIN_SAMPLES} logged trades\n"
            f"SL: {SL_PCT*100:.1f}% | TP: {TP_PCT*100:.1f}% | Max hold: {MAX_HOLD_M}min\n"
            f"Risk: {RISK_PCT*100:.0f}% per trade | Max positions: {MAX_POS}"
        )

        while True:
            try:
                self.cycle += 1
                signals_this_cycle = 0
                now_utc = datetime.now(timezone.utc)
                now_h   = now_utc.hour
                now_m   = now_utc.minute

                # Daily summary at midnight UTC
                if now_h == 0 and now_m == 0:
                    if time.time() - getattr(self, "_last_summary", 0) > 3600:
                        self._last_summary = time.time()
                        threading.Thread(
                            target=self._daily_summary, daemon=True
                        ).start()

                # ML retrain check
                if self.ml.should_retrain():
                    threading.Thread(target=self.ml.train, daemon=True).start()

                # Scan all coins
                for symbol in COINS:
                    if self._is_cooling(symbol): continue
                    sig = self.check_coin(symbol)
                    if sig:
                        self._execute(sig)
                        signals_this_cycle += 1
                    time.sleep(0.3)  # rate limit friendly

                # Heartbeat every 100 cycles
                if self.cycle % 100 == 0:
                    n_logged = self.ml._count_completed()
                    ml_status = f"Model active (AUC>{0.55:.2f})" if self.ml.model else f"Warming up ({n_logged}/{ML_MIN_SAMPLES} trades)"
                    print(f"[Cycle #{self.cycle}] Signals: {signals_this_cycle} | "
                          f"ML: {ml_status}")

                # Print alive message every 10 cycles (~100s)
                if self.cycle % 10 == 0:
                    ml_trades = self.ml._count_completed()
                    ml_str = (f"Active ({ml_trades} trades)"
                              if self.ml.model else
                              f"Warming up ({ml_trades}/{ML_MIN_SAMPLES} trades)")
                    print(f"[Cycle #{self.cycle}] Signals: {signals_this_cycle} | ML: {ml_str}")

                time.sleep(10)  # scan every 10 seconds

            except KeyboardInterrupt:
                print("\nStopped.")
                break
            except Exception as e:
                import traceback
                print(f"[ERROR] {e}")
                print(traceback.format_exc())
                time.sleep(15)

if __name__ == "__main__":
    scanner = OrderFlowScanner()
    scanner.run()
