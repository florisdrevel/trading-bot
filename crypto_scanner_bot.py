"""
╔══════════════════════════════════════════════════════════════════════╗
║         CRYPTO QUANT SCANNER  v4.0  —  TOP 400 COIN SWEEP           ║
║  Concurrent  |  Pre-filtered  |  Cached HTF  |  Signal-only mode    ║
╚══════════════════════════════════════════════════════════════════════╝

SETUP:
    pip install ccxt pandas pandas_ta requests python-dotenv

.env file (same folder as this script):
    TELEGRAM_TOKEN=your_bot_token
    TELEGRAM_CHAT_ID=your_chat_id

Run:
    python crypto_scanner_bot.py
"""

# Pure pandas TA implementation — no external dependencies needed
import sys
import pandas as _pd_ta
import numpy as _np_ta

class _PurePandasTA:
    """Drop-in pandas_ta replacement using pure pandas/numpy."""
    @staticmethod
    def rsi(close, length=14, **kw):
        delta = close.diff()
        gain  = delta.clip(lower=0).rolling(length).mean()
        loss  = (-delta.clip(upper=0)).rolling(length).mean()
        rs    = gain / loss.replace(0, _np_ta.nan)
        return 100 - 100/(1+rs)

    @staticmethod
    def ema(close, length=20, **kw):
        return close.ewm(span=length, adjust=False).mean()

    @staticmethod
    def atr(high, low, close, length=14, **kw):
        tr = _pd_ta.concat([high-low,(high-close.shift()).abs(),
                            (low-close.shift()).abs()],axis=1).max(axis=1)
        return tr.rolling(length).mean()

    @staticmethod
    def macd(close, fast=12, slow=26, signal=9, **kw):
        ema_fast = close.ewm(span=fast, adjust=False).mean()
        ema_slow = close.ewm(span=slow, adjust=False).mean()
        macd_line = ema_fast - ema_slow
        sig_line  = macd_line.ewm(span=signal, adjust=False).mean()
        return _pd_ta.DataFrame({
            f"MACD_{fast}_{slow}_{signal}": macd_line,
            f"MACDs_{fast}_{slow}_{signal}": sig_line,
            f"MACDh_{fast}_{slow}_{signal}": macd_line - sig_line,
        })

    @staticmethod
    def stoch(high, low, close, k=14, d=3, smooth_k=3, **kw):
        lo = low.rolling(k).min(); hi = high.rolling(k).max()
        k_pct = 100*(close-lo)/(hi-lo+1e-10)
        k_s   = k_pct.rolling(smooth_k).mean()
        return _pd_ta.DataFrame({
            f"STOCHk_{k}_{d}_{smooth_k}": k_s,
            f"STOCHd_{k}_{d}_{smooth_k}": k_s.rolling(d).mean(),
        })

    @staticmethod
    def bbands(close, length=20, std=2.0, **kw):
        mid = close.rolling(length).mean(); sd = close.rolling(length).std()
        upper = mid+std*sd; lower = mid-std*sd
        return _pd_ta.DataFrame({
            f"BBL_{length}_{std}": lower, f"BBM_{length}_{std}": mid,
            f"BBU_{length}_{std}": upper,
            f"BBB_{length}_{std}": (upper-lower)/mid*100,
            f"BBP_{length}_{std}": (close-lower)/(upper-lower+1e-10),
        })

    @staticmethod
    def adx(high, low, close, length=14, **kw):
        tr  = _pd_ta.concat([high-low,(high-close.shift()).abs(),
                             (low-close.shift()).abs()],axis=1).max(axis=1)
        atr = tr.ewm(span=length, adjust=False).mean()
        up  = high.diff(); dn = -low.diff()
        pdm = _pd_ta.Series(_np_ta.where((up>dn)&(up>0), up, 0), index=close.index)
        ndm = _pd_ta.Series(_np_ta.where((dn>up)&(dn>0), dn, 0), index=close.index)
        pdi = 100*pdm.ewm(span=length,adjust=False).mean()/atr.replace(0,_np_ta.nan)
        ndi = 100*ndm.ewm(span=length,adjust=False).mean()/atr.replace(0,_np_ta.nan)
        dx  = 100*(pdi-ndi).abs()/(pdi+ndi).replace(0,_np_ta.nan)
        return _pd_ta.DataFrame({
            f"ADX_{length}": dx.ewm(span=length,adjust=False).mean(),
            f"DMP_{length}": pdi, f"DMN_{length}": ndi,
        })

    @staticmethod
    def kc(high, low, close, length=20, scalar=2.0, **kw):
        mid = close.ewm(span=length, adjust=False).mean()
        tr  = _pd_ta.concat([high-low,(high-close.shift()).abs(),
                             (low-close.shift()).abs()],axis=1).max(axis=1)
        atr = tr.rolling(length).mean()
        return _pd_ta.DataFrame({
            f"KCLe_{length}_{scalar}": mid-scalar*atr,
            f"KCBe_{length}_{scalar}": mid,
            f"KCUe_{length}_{scalar}": mid+scalar*atr,
        })

    @staticmethod
    def vwap(high, low, close, volume, **kw):
        tp = (high+low+close)/3
        return (tp*volume).cumsum()/volume.cumsum()

    @staticmethod
    def ichimoku(high, low, close, **kw):
        return _pd_ta.DataFrame(), _pd_ta.DataFrame()

ta = _PurePandasTA()

import os, time, threading
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Optional
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import pandas as pd
import pandas_ta as ta
import ccxt
from dotenv import load_dotenv, find_dotenv

load_dotenv(find_dotenv(), override=True)

# ── Trade Executor (Bitget) ───────────────────────────────────
try:
    from trade_executor import executor as _trade_executor, MAX_OPEN_POSITIONS
    _EXECUTOR_AVAILABLE = True
    print("  [EX] Executor loaded ✅")
except ImportError:
    _trade_executor     = None
    _EXECUTOR_AVAILABLE = False
    MAX_OPEN_POSITIONS  = 3  # fallback (matches executor)

# ── ML Engine ─────────────────────────────────────────────────
try:
    from ml_engine     import predict as ml_predict, get_model as ml_get_model
    from ml_data_store import record_signal as ml_record_signal
    _ML_AVAILABLE = True
    _ml_model     = ml_get_model()
    print(f"  [ML] ML engine loaded ✅  model ready: {_ml_model.ready}")
except ImportError:
    _ML_AVAILABLE      = False
    _ml_model          = None
    ml_predict         = lambda sig: -1.0
    ml_record_signal   = lambda sig, **kw: None
    print("  [ML] ML engine not available — score-based ranking only")

# ── ML Config: auto-load optimised parameters if available ────
_ML_CONFIG_PATH = os.getenv("ML_CONFIG_PATH", "/app/ml_config.json")
def _load_ml_config():
    """Load ML-optimised parameters if available."""
    if not os.path.exists(_ML_CONFIG_PATH):
        return
    try:
        import json as _json
        with open(_ML_CONFIG_PATH) as f:
            cfg = _json.load(f)
        global MIN_SCORE, MIN_RR, SL_MULT, TP2_MULT
        MIN_SCORE = float(cfg.get("MIN_SCORE",  MIN_SCORE))
        MIN_RR    = float(cfg.get("MIN_RR",     MIN_RR))
        SL_MULT   = float(cfg.get("SL_MULT",    SL_MULT))
        TP2_MULT  = float(cfg.get("TP2_MULT",   TP2_MULT))
        print(f"  [ML] Config loaded: MIN_SCORE={MIN_SCORE} "
              f"SL={SL_MULT} TP2={TP2_MULT} RR={MIN_RR}")
    except Exception as e:
        print(f"  [ML] Config load error: {e}")

_load_ml_config()

# ──────────────────────────────────────────────
#  ⚙️  CONFIGURATION
# ──────────────────────────────────────────────
TOP_N_COINS      = 150      # Expanded universe — more candidates = better picks
WORKERS          = 12        # Threads — scales with universe size
SYMBOL_REFRESH   = 1800      # Re-rank coins every 30 min (seconds)
HEARTBEAT_EVERY  = 3600      # Telegram status ping interval (seconds)

# ── Pre-filter thresholds (cheap checks before heavy indicator work) ──
MIN_VOLUME_USD   = 7_000_000   # 24h volume — 100x our notional, blocks thin coins
MIN_PRICE_CHANGE = 0.1        # Lowered — catch setups in low-vol market
MAX_PRICE_CHANGE = 25.0       # Ignore pumped/rugged coins already >25%
MIN_TRADES       = 1_000      # Min 24h trade count — real liquidity check

# ── Signal quality gates ──
MIN_SCORE        = 6.5        # ELITE signals — strong but achievable

# Correlation groups — max 1 open position per group at a time
CORR_GROUPS = [
    {"BTC", "ETH", "BNB", "SOL", "AVAX", "ARB", "OP", "MATIC"},   # large cap L1/L2
    {"DOGE", "SHIB", "PEPE", "BONK", "FLOKI", "WIF", "TRUMP"},     # meme coins
    {"LINK", "UNI", "AAVE", "CRV", "MKR", "ENA"},                  # DeFi
    {"FET", "RENDER", "WLD"},                                        # AI inference tokens
    {"TAO", "NEAR"},                                                   # AI infrastructure
]
MIN_RR           = 2.0        # Minimum 2:1 R/R — only asymmetric setups

# ── HTF cache — 4h/1d data doesn't change fast, no need to re-fetch every cycle ──
HTF_CACHE_TTL    = {
    "4h": 240,   # re-fetch 4h data every 4 minutes
    "1d": 1800,  # re-fetch 1d data every 30 minutes
}

# OHLCV cache — shared across threads
_ohlcv_cache: dict = {}

# ══════════════════════════════════════════════════════
#  FUTURES STRATEGY PARAMETERS  — VOLATILITY HARVESTER
# ══════════════════════════════════════════════════════
ACCOUNT_SIZE     = 10_000   # ← YOUR ACCOUNT IN USD — edit this
RISK_PER_TRADE   = 0.01     # 1% account risked per base signal
MAX_LEVERAGE     = 20       # Hard cap regardless of signal

# ATR multipliers for all levels
SL_MULT          = 1.5      # SL  = entry ± 1.5×ATR
TP1_MULT         = 1.0      # TP1 = entry ± 1.0×ATR
TP2_MULT         = 3.5      # TP2 = entry ± 3.0×ATR  (45% close)
TP3_MULT         = 5.0        # Realistic runner — achievable in current market      # TP3 = entry ± 5.5×ATR  (20% runner)

# Partial close percentages
TP1_CLOSE_PCT    = 0.35     # Close 35% at TP1
TP2_CLOSE_PCT    = 0.45     # Close 45% at TP2
TP3_CLOSE_PCT    = 0.20     # Close 20% runner at TP3

# Signal tiers: (min_score, risk_mult, lev_low, lev_normal, lev_high, label)
# Leverage is adaptive to volatility regime (ATR% of price)
SIGNAL_TIERS = [
    (8.5, 2.0, 20, 15, 10, "💥 APEX"),
    (7.0, 1.5, 15, 12,  8, "🔥 ELITE"),
    (5.5, 1.2, 12,  8,  5, "⚡ HIGH"),
    (2.5, 1.0,  8,  5,  3, "🔹 BASE"),
]

# ── Alert dedup: same coin+direction silent for this many seconds ──
ALERT_COOLDOWN   = 14400     # 4 hours — prevents overtrading same coin

# ══════════════════════════════════════════════════════
#  RISK GUARD PARAMETERS  — all four hard rules
# ══════════════════════════════════════════════════════
DAILY_LOSS_LIMIT   = 0.05    # 5% account loss → halt all signals for 24h
DAILY_R_TARGET     = 5.0     # Stop new signals once 5R profit banked today
                               # 5R = 5% of account = locks in the day's gains

# Trading session windows (UTC hours) — signals scored higher in active sessions
SESSION_WINDOWS = {
    "LONDON": (7,  12),   # London Open — only profitable session (backtest proven)
    "ASIA":   (0,   4),   # Asia Open
}
SESSION_SCORE_MULT = {
    "LONDON": 1.2,   # 20% score bonus
    "ASIA":   1.0,   # baseline
    "DEAD":   0.8,   # 20% penalty
}
# NY session (13-20 UTC) BLOCKED — backtest shows 53% of trades, all losing
# Market makers hunt stops aggressively during NY high-volume hours
NY_BLOCK_START   = 13
NY_BLOCK_END     = 20
MAX_OPEN_RISK_PCT  = 0.05    # 5% max simultaneous open risk (5 trades × 1%)
NEWS_BLACKOUT_MIN  = 30      # suppress signals 30 min before major events
NEWS_WARN_MIN      = 60      # warn you 60 min before events

# Scheduled macro events (UTC hour, minute, description)
# Add/remove as needed — these fire every week or on known dates
# Format: (weekday 0=Mon, hour, minute, "label")  — use -1 for any weekday
MACRO_EVENTS = [
    # US CPI — typically 2nd or 3rd Tuesday/Wednesday of month 08:30 ET = 13:30 UTC
    # FOMC — 8x per year, Wednesday 14:00 ET = 19:00 UTC
    # These are approximate weekly placeholders — bot will warn near these windows
    (-1, 13, 30, "🇺🇸 US CPI / PPI (est)"),
    (-1, 19,  0, "🏦 FOMC / Fed Speaker"),
    (-1, 14, 30, "📊 US Jobs / GDP Data"),
    (-1,  8, 30, "🇬🇧 UK CPI / BoE"),
    (-1,  9,  0, "🇪🇺 ECB / EU CPI"),
]

# ── Scan loop: process all qualifying coins then immediately restart ──
# CYCLE_PAUSE removed — scanner runs continuously with zero pause

STABLECOIN_BLACKLIST = {
    "USDT","USDC","BUSD","TUSD","DAI","FRAX","USDP","GUSD","LUSD","MIM",
    "HUSD","SUSD","USTC","USDD","FDUSD","PYUSD","CRVUSD","EURC","EURS"
}
# ──────────────────────────────────────────────
#  TELEGRAM
# ──────────────────────────────────────────────
def send_telegram(msg: str, silent: bool = False) -> bool:
    token   = os.getenv("TELEGRAM_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print(f"[TELEGRAM NOT CONFIGURED]\n{msg}\n")
        return False
    url     = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id":              chat_id,
        "text":                 msg,
        "parse_mode":           "HTML",
        "disable_notification": silent,
    }
    try:
        r = requests.post(url, json=payload, timeout=15)
        if not r.ok:
            print(f"Telegram error: {r.status_code} {r.text[:200]}")
        return r.ok
    except Exception as e:
        print(f"Telegram send failed: {e}")
        return False




def get_session() -> tuple[str, float]:
    """Return (session_name, score_multiplier) for current UTC hour."""
    hour = datetime.now(timezone.utc).hour
    for name, (start, end) in SESSION_WINDOWS.items():
        if start <= hour < end:
            return name, SESSION_SCORE_MULT[name]
    return "DEAD", SESSION_SCORE_MULT["DEAD"]


# ══════════════════════════════════════════════════════
#  RISK GUARD — all 4 hard rules automated
# ══════════════════════════════════════════════════════
class RiskGuard:
    """
    Enforces all four hard risk rules automatically:
    1. Daily loss limit (5%) → 24h halt
    2. Max open risk (3%) → skip new signals
    3. News blackout (30min before events) → suppress signals
    4. Daily R-target (5R) → protect gains, stop signaling
    """
    def __init__(self):
        self.open_trades:    dict  = {}     # sym → {risk_pct, direction, ts}
        self.daily_pnl_pct:  float = 0.0
        self.daily_r_banked: float = 0.0
        self.halted_until:   float = 0.0
        self.last_day:       str   = ""
        self._lock = threading.Lock()

    def _reset_day_if_needed(self):
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if today != self.last_day:
            self.daily_pnl_pct  = 0.0
            self.daily_r_banked = 0.0
            self.last_day = today

    def record_pnl(self, pnl_pct: float, r_gained: float = 0.0):
        with self._lock:
            self._reset_day_if_needed()
            self.daily_pnl_pct  += pnl_pct
            self.daily_r_banked += max(r_gained, 0.0)
            if self.daily_pnl_pct <= -DAILY_LOSS_LIMIT * 100:
                self.halted_until = time.time() + 86400
                _m = (
                    "\U0001f6a8 <b>DAILY LOSS LIMIT HIT</b>\n"
                    f"P&L today: <b>{self.daily_pnl_pct:.1f}%</b>\n"
                    f"Limit: {DAILY_LOSS_LIMIT*100:.0f}%\n\n"
                    "\U0001f6d1 <b>All signals halted for 24 hours.</b>\n"
                    "Close all positions. Step away. Review tomorrow."
                )
                send_telegram(_m)

    def is_halted(self) -> tuple:
        with self._lock:
            self._reset_day_if_needed()
        if time.time() < self.halted_until:
            hrs = (self.halted_until - time.time()) / 3600
            return True, f"Daily loss limit — {hrs:.1f}h remaining"
        if self.daily_r_banked >= DAILY_R_TARGET:
            return True, f"Daily R-target hit ({self.daily_r_banked:.1f}R \u2265 {DAILY_R_TARGET}R) \U0001f512"
        if self.daily_pnl_pct <= -DAILY_LOSS_LIMIT * 100:
            self.halted_until = time.time() + 86400
            return True, f"Daily loss limit ({self.daily_pnl_pct:.1f}%)"
        return False, ""

    def open_risk_pct(self) -> float:
        with self._lock:
            return sum(t["risk_pct"] for t in self.open_trades.values())

    def add_trade(self, symbol: str, risk_pct: float, direction: str):
        with self._lock:
            self.open_trades[symbol] = {
                "risk_pct":  risk_pct,
                "direction": direction,
                "ts":        time.time(),
            }

    def remove_trade(self, symbol: str):
        with self._lock:
            self.open_trades.pop(symbol, None)

    def check_open_risk(self) -> tuple:
        total = self.open_risk_pct()
        if total >= MAX_OPEN_RISK_PCT * 100:
            return True, (
                "\u26a0\ufe0f <b>MAX OPEN RISK REACHED</b>\n"
                f"At risk: <b>{total:.1f}%</b> / {MAX_OPEN_RISK_PCT*100:.0f}% limit\n"
                "No new signals until a position closes."
            )
        return False, ""

    def news_status(self) -> tuple:
        now_utc  = datetime.now(timezone.utc)
        weekday  = now_utc.weekday()
        now_min  = now_utc.hour * 60 + now_utc.minute
        for (ev_weekday, ev_hour, ev_min, label) in MACRO_EVENTS:
            if ev_weekday != -1 and ev_weekday != weekday:
                continue
            event_min = ev_hour * 60 + ev_min
            diff      = event_min - now_min
            if 0 <= diff <= NEWS_BLACKOUT_MIN:
                return "blackout", (
                    f"\U0001f6ab <b>NEWS BLACKOUT</b>\n"
                    f"{label}\n"
                    f"Event in <b>{diff}min</b> — signals suppressed.\n"
                    "Consider tightening SL on open positions."
                )
            elif NEWS_BLACKOUT_MIN < diff <= NEWS_WARN_MIN:
                return "warn", (
                    f"\u23f0 <b>MACRO EVENT WARNING</b>\n"
                    f"{label} in <b>{diff}min</b>\n"
                    "Consider skipping new entries or reducing size."
                )
        return "clear", ""


# Singleton — shared across all threads
guard = RiskGuard()


# ──────────────────────────────────────────────
#  EXCHANGE  (Binance public — no keys needed)
# ──────────────────────────────────────────────
exchange     = ccxt.binance({"enableRateLimit": True, "timeout": 30_000})
_ex_lock     = threading.Lock()   # ccxt is not thread-safe; serialize all calls

def _ex_call(fn, *args, **kwargs):
    """Thread-safe exchange call with simple retry."""
    for attempt in range(3):
        try:
            with _ex_lock:
                return fn(*args, **kwargs)
        except ccxt.RateLimitExceeded:
            time.sleep(2 ** attempt)
        except Exception as e:
            if attempt == 2:
                raise
            time.sleep(1)


# ── Ticker cache: fetch ALL tickers in one call, reuse for pre-filter + score ──
_ticker_cache:     dict = {}
_ticker_cache_ts:  float = 0
_TICKER_TTL        = 60   # refresh ticker snapshot every 60s

def get_all_tickers() -> dict:
    global _ticker_cache, _ticker_cache_ts
    if time.time() - _ticker_cache_ts < _TICKER_TTL and _ticker_cache:
        return _ticker_cache
    try:
        tickers = _ex_call(exchange.fetch_tickers)
        _ticker_cache    = tickers
        _ticker_cache_ts = time.time()
        return tickers
    except Exception as e:
        print(f"Ticker fetch error: {e}")
        return _ticker_cache


def load_top_symbols(n: int = TOP_N_COINS) -> list:
    """
    Rank all USDT pairs by 24h volume. Returns list of (symbol, ticker_dict)
    for the top-N, with stablecoins and leverage tokens removed.
    """
    print(f"  Ranking top {n} symbols by 24h volume...")
    try:
        _ex_call(exchange.load_markets)
    except Exception as e:
        print(f"  load_markets error: {e}")
    tickers = get_all_tickers()
    rows = []
    for sym, t in tickers.items():
        if not sym.endswith("/USDT"):
            continue
        base = sym.split("/")[0]
        if base in STABLECOIN_BLACKLIST:
            continue
        if any(x in base for x in ["UP","DOWN","BEAR","BULL","3L","3S","2L","2S"]):
            continue
        vol = t.get("quoteVolume") or 0
        if vol < MIN_VOLUME_USD:
            continue
        rows.append((sym, vol, t))
    rows.sort(key=lambda x: x[1], reverse=True)
    result = [(r[0], r[2]) for r in rows[:n]]
    print(f"  Universe: {len(result)} symbols selected")
    return result


def fetch_ohlcv(symbol: str, tf: str, limit: int) -> Optional[pd.DataFrame]:
    ttl = HTF_CACHE_TTL.get(tf, 0)   # 1h has no cache (always fresh)
    cache_key = (symbol, tf)
    if ttl > 0:
        cached = _ohlcv_cache.get(cache_key)
        if cached and (time.time() - cached[1]) < ttl:
            return cached[0]
    try:
        raw = _ex_call(exchange.fetch_ohlcv, symbol, tf, limit=limit)
        if len(raw) < 50:
            return None
        df = pd.DataFrame(raw, columns=["ts","Open","High","Low","Close","Vol"])
        df["ts"] = pd.to_datetime(df["ts"], unit="ms")
        df.set_index("ts", inplace=True)
        df = df.astype(float)
        if ttl > 0:
            _ohlcv_cache[cache_key] = (df, time.time())
        return df
    except Exception as e:
        print(f"  ⚠  {symbol} [{tf}] fetch: {e}")
        return None


# ══════════════════════════════════════════════════════════════
#  SMART MONEY CONCEPTS — FVG · SWEEP · ORDER BLOCK
#  Inspired by ICT / Craig Percoco methodology
# ══════════════════════════════════════════════════════════════

def find_fvgs(df: "pd.DataFrame", lookback: int = 30) -> list:
    """
    Detect Fair Value Gaps in the last N candles.
    FVG = 3-candle imbalance. Price is magnetically drawn to fill these.
    Returns list sorted by proximity to current price.
    """
    if len(df) < 4:
        return []
    price  = float(df["Close"].iloc[-1])
    result = []
    n = min(lookback, len(df) - 2)

    for i in range(2, n + 2):
        idx = len(df) - i
        if idx < 2:
            break
        c0_high = float(df["High"].iloc[idx - 2])
        c0_low  = float(df["Low"].iloc[idx - 2])
        c2_high = float(df["High"].iloc[idx])
        c2_low  = float(df["Low"].iloc[idx])
        c2_close= float(df["Close"].iloc[idx])

        # Bullish FVG: gap above (c0 high < c2 low)
        if c0_high < c2_low:
            size_pct = (c2_low - c0_high) / c2_close * 100
            if size_pct > 0.08:
                mid = (c2_low + c0_high) / 2
                result.append({
                    "type": "BULL", "top": c2_low, "bottom": c0_high,
                    "mid": mid, "size_pct": round(size_pct, 3),
                    "dist_pct": abs(mid - price) / price * 100,
                    "above_price": mid > price,
                })

        # Bearish FVG: gap below (c0 low > c2 high)
        elif c0_low > c2_high:
            size_pct = (c0_low - c2_high) / c2_close * 100
            if size_pct > 0.08:
                mid = (c0_low + c2_high) / 2
                result.append({
                    "type": "BEAR", "top": c0_low, "bottom": c2_high,
                    "mid": mid, "size_pct": round(size_pct, 3),
                    "dist_pct": abs(mid - price) / price * 100,
                    "above_price": mid > price,
                })

    # Sort by proximity
    result.sort(key=lambda x: x["dist_pct"])
    return result


def get_fvg_tp(fvgs: list, direction: str, entry_price: float,
               tp2_fallback: float, tp3_fallback: float, sl: float = 0.0) -> tuple[float, float]:
    """
    Find the nearest FVG midpoint in the trade direction.
    Returns (tp2, tp3) — FVG-anchored when available, ATR fallback otherwise.
    """
    if not fvgs:
        return tp2_fallback, tp3_fallback

    if direction == "LONG":
        # For longs, find bullish FVGs ABOVE entry (draws price up)
        targets = [f for f in fvgs if f["type"] == "BULL" and f["mid"] > entry_price]
        if not targets:
            targets = [f for f in fvgs if f["above_price"] and f["mid"] > entry_price]
    else:
        # For shorts, find bearish FVGs BELOW entry (draws price down)
        targets = [f for f in fvgs if f["type"] == "BEAR" and f["mid"] < entry_price]
        if not targets:
            targets = [f for f in fvgs if not f["above_price"] and f["mid"] < entry_price]

    if not targets:
        return tp2_fallback, tp3_fallback

    # Sort by distance from entry
    targets.sort(key=lambda x: abs(x["mid"] - entry_price))

    tp2_fvg = targets[0]["mid"]   # nearest FVG midpoint = TP2
    tp3_fvg = targets[-1]["mid"] if len(targets) > 1 else tp3_fallback  # furthest = TP3

    # Only use FVG if it doesn't significantly degrade R/R vs ATR target
    if sl > 0:
        risk   = abs(entry_price - sl)
        rr_fvg = abs(tp2_fvg     - entry_price) / risk if risk > 0 else 0
        rr_atr = abs(tp2_fallback - entry_price) / risk if risk > 0 else 0
        if rr_fvg < rr_atr * 0.85:
            return tp2_fallback, tp3_fallback

    max_dist = abs(entry_price - tp3_fallback) * 2.5
    if abs(tp2_fvg - entry_price) > max_dist:
        return tp2_fallback, tp3_fallback

    return round(tp2_fvg, 8), round(tp3_fvg, 8)


def detect_liquidity_sweep(df: "pd.DataFrame", lookback: int = 15) -> dict | None:
    """
    Detects a liquidity sweep on the last candle.
    Sweep = price wicked beyond recent swing high/low then closed back inside.
    This is Craig's key entry trigger — enter AFTER the stop hunt.
    """
    if len(df) < lookback + 2:
        return None

    recent     = df.iloc[-(lookback + 1):-1]
    last       = df.iloc[-1]
    swing_high = float(recent["High"].max())
    swing_low  = float(recent["Low"].min())
    hi, lo     = float(last["High"]), float(last["Low"])
    cl         = float(last["Close"])

    # Bearish sweep: wicked above swing high, closed below it
    if hi > swing_high and cl < swing_high:
        wick = (hi - swing_high) / swing_high * 100
        if wick > 0.05:
            return {"type": "BEAR_SWEEP", "level": swing_high,
                    "wick_pct": round(wick, 3)}

    # Bullish sweep: wicked below swing low, closed above it
    if lo < swing_low and cl > swing_low:
        wick = (swing_low - lo) / swing_low * 100
        if wick > 0.05:
            return {"type": "BULL_SWEEP", "level": swing_low,
                    "wick_pct": round(wick, 3)}
    return None


def detect_order_block(df: "pd.DataFrame", lookback: int = 40) -> dict | None:
    """
    Finds the most recent Order Block — consolidation zone before a strong move.
    Bullish OB: 3+ red candles → strong green candle (demand zone below price)
    Bearish OB: 3+ green candles → strong red candle (supply zone above price)
    """
    if len(df) < lookback + 5:
        return None

    recent = df.iloc[-lookback:]
    closes = recent["Close"].values.astype(float)
    opens  = recent["Open"].values.astype(float)
    highs  = recent["High"].values.astype(float)
    lows   = recent["Low"].values.astype(float)
    price  = closes[-1]

    for i in range(3, len(recent) - 1):
        body_size = abs(closes[i] - opens[i]) / opens[i] * 100

        # Bullish OB: 3+ red candles then strong green
        if closes[i] > opens[i] and body_size > 0.3:
            if all(closes[j] < opens[j] for j in range(i-3, i)):
                ob_high = highs[i-1]; ob_low = lows[i-1]
                if ob_high < price:  # OB must be below current price
                    return {"type": "BULL_OB", "top": ob_high, "bottom": ob_low,
                            "mid": (ob_high + ob_low) / 2}

        # Bearish OB: 3+ green candles then strong red
        if closes[i] < opens[i] and body_size > 0.3:
            if all(closes[j] > opens[j] for j in range(i-3, i)):
                ob_high = highs[i-1]; ob_low = lows[i-1]
                if ob_low > price:   # OB must be above current price
                    return {"type": "BEAR_OB", "top": ob_high, "bottom": ob_low,
                            "mid": (ob_high + ob_low) / 2}
    return None

# ──────────────────────────────────────────────
#  INDICATORS  (pandas_ta)
# ──────────────────────────────────────────────
def enrich(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    c, h, l, v = df["Close"], df["High"], df["Low"], df["Vol"]

    # Trend
    df["ema20"]  = ta.ema(c, length=20)
    df["ema50"]  = ta.ema(c, length=50)
    df["ema200"] = ta.ema(c, length=200)

    # Momentum
    df["rsi"] = ta.rsi(c, length=14)

    # MACD — column names vary by pandas_ta version; detect by prefix
    macd = ta.macd(c, fast=12, slow=26, signal=9)
    if macd is not None:
        macd_col  = [col for col in macd.columns if col.startswith("MACD_")][0]
        macds_col = [col for col in macd.columns if col.startswith("MACDs")][0]
        macdh_col = [col for col in macd.columns if col.startswith("MACDh")][0]
        df["macd"]   = macd[macd_col]
        df["macd_s"] = macd[macds_col]
        df["macd_h"] = macd[macdh_col]
    else:
        df["macd"] = df["macd_s"] = df["macd_h"] = 0.0

    # Stochastic RSI — column names vary by version
    stoch = ta.stochrsi(c, length=14)
    if stoch is not None:
        k_cols = [col for col in stoch.columns if col.lower().endswith("k")]
        d_cols = [col for col in stoch.columns if col.lower().endswith("d")]
        df["stoch_k"] = stoch[k_cols[0]] if k_cols else 50
        df["stoch_d"] = stoch[d_cols[0]] if d_cols else 50
    else:
        df["stoch_k"] = df["stoch_d"] = 50

    # Volatility
    df["atr"]    = ta.atr(h, l, c, length=14)
    bb           = ta.bbands(c, length=20, std=2)

    # ── Bollinger column names differ across pandas_ta versions
    #    Try explicit names first, then fall back to positional detection
    def _bb_col(bb_df, prefix):
        """Find a bbands column by prefix (BBU/BBM/BBL/BBP), version-safe."""
        for col in bb_df.columns:
            if col.startswith(prefix):
                return bb_df[col]
        raise KeyError(f"Could not find bbands column '{prefix}' in {list(bb_df.columns)}")

    df["bb_up"]  = _bb_col(bb, "BBU")
    df["bb_mid"] = _bb_col(bb, "BBM")
    df["bb_lo"]  = _bb_col(bb, "BBL")
    df["bb_pct"] = _bb_col(bb, "BBP")   # 0=lower band, 1=upper band

    # Volume
    df["vol_ma20"] = ta.sma(v, length=20)
    df["vol_ratio"] = v / df["vol_ma20"].replace(0, float("nan"))

    # Squeeze momentum (TTM Squeeze proxy)
    kc           = ta.kc(h, l, c, length=20, scalar=1.5)
    if kc is not None:
        def _kc_col(kc_df, prefix):
            for col in kc_df.columns:
                if col.startswith(prefix):
                    return kc_df[col]
            return None
        kc_upper = _kc_col(kc, "KCU")
        kc_lower = _kc_col(kc, "KCL")
        if kc_upper is not None and kc_lower is not None:
            df["sq_on"]  = (df["bb_up"] < kc_upper) & (df["bb_lo"] > kc_lower)
            df["sq_off"] = ~df["sq_on"]
        else:
            df["sq_on"]  = False
            df["sq_off"] = True
    else:
        df["sq_on"]  = False
        df["sq_off"] = True

    # Ichimoku (simplified) — senkou lines are shifted forward; NaN-safe
    try:
        nine_hi  = h.rolling(9).max()
        nine_lo  = l.rolling(9).min()
        df["tenkan"]   = (nine_hi + nine_lo) / 2
        df["kijun"]    = (h.rolling(26).max() + l.rolling(26).min()) / 2
        # Use shift(-26) so future cloud aligns with current candle index
        senkou_a_raw   = ((df["tenkan"] + df["kijun"]) / 2).shift(-26)
        senkou_b_raw   = ((h.rolling(52).max() + l.rolling(52).min()) / 2).shift(-26)
        # Fill with last valid value so iloc[-1] always has a number
        df["senkou_a"] = senkou_a_raw.ffill().bfill()
        df["senkou_b"] = senkou_b_raw.ffill().bfill()
    except Exception:
        df["tenkan"] = df["kijun"] = df["senkou_a"] = df["senkou_b"] = float("nan")

    # OBV
    df["obv"]    = ta.obv(c, v)
    df["obv_ema"] = ta.ema(df["obv"], length=20)

    # Williams %R
    df["willr"]  = ta.willr(h, l, c, length=14)

    # ADX — column names vary by pandas_ta version
    adx = ta.adx(h, l, c, length=14)
    if adx is not None:
        adx_col = [col for col in adx.columns if col.startswith("ADX")][0]
        dmp_col = [col for col in adx.columns if col.startswith("DMP")][0]
        dmn_col = [col for col in adx.columns if col.startswith("DMN")][0]
        df["adx"] = adx[adx_col]
        df["dmp"] = adx[dmp_col]
        df["dmn"] = adx[dmn_col]
    else:
        df["adx"] = df["dmp"] = df["dmn"] = 0.0

    # Candle patterns
    df["doji"]   = (abs(c - df["Open"]) / (h - l + 1e-9)) < 0.1
    df["bull_engulf"] = (df["Open"].shift(1) > c.shift(1)) & (df["Open"] < c) & \
                        (df["Open"] < c.shift(1)) & (c > df["Open"].shift(1))
    df["bear_engulf"] = (df["Open"].shift(1) < c.shift(1)) & (df["Open"] > c) & \
                        (df["Open"] > c.shift(1)) & (c < df["Open"].shift(1))

    return df


# ──────────────────────────────────────────────
#  SIGNAL SCORING  (0–10 composite)
# ──────────────────────────────────────────────
@dataclass
class SignalResult:
    symbol:       str
    direction:    str          # LONG / SHORT
    score:        float
    confidence:   str
    price:        float
    entry:        float
    tp1:          float
    tp2:          float
    tp3:          float
    sl:           float
    rr:           float
    atr:          float
    regime:       str = "RANGING"   # TRENDING / RANGING / VOLATILE
    reasons:      list[str] = field(default_factory=list)
    # indicator snapshot
    rsi:          float = 0
    macd_h:       float = 0
    adx:          float = 0
    vol_ratio:    float = 0
    bb_pct:       float = 0
    willr:        float = 0
    squeeze:      bool  = False
    obv_rising:   bool  = False
    above_cloud:  bool  = False
    pct_24h:      float = 0


def _f(val, default=0.0):
    """Null-safe float conversion — returns default for None/NaN.
    Pass default=None to get None back instead of 0.0 for missing values."""
    if val is None:
        return default
    try:
        v = float(val)
        if v != v:   # NaN
            return default
        return v
    except (TypeError, ValueError):
        return default

def _b(val, default=False) -> bool:
    """Null-safe bool conversion."""
    if val is None:
        return default
    try:
        v = bool(val)
        return v
    except:
        return default


def score_symbol(symbol: str, df1h: pd.DataFrame, df4h: pd.DataFrame, df1d: pd.DataFrame,
                  ticker: dict) -> Optional[SignalResult]:
    """
    Two-gate scoring system:
      Gate 1 — Trend alignment  (always-on indicators, establish direction)
      Gate 2 — Confirmation     (momentum/volume/pattern indicators)
    Signal fires when: total_score >= MIN_SCORE AND confirmations >= MIN_CONFIRMATIONS
    """
    r1  = df1h.iloc[-1]
    r4  = df4h.iloc[-1]
    rd  = df1d.iloc[-1]
    price = _f(r1["Close"])
    if price <= 0:
        return None

    long_pts  = 0.0
    short_pts = 0.0
    long_confirms  = 0
    short_confirms = 0
    reasons_l = []
    reasons_s = []
    score_regime_mult = 1.0  # default — updated by regime block below

    # ════════════════════════════════════════════
    # GATE 1 — TREND  (always fires one side, max 4.5 pts)
    # These always contribute — they establish direction bias
    # ════════════════════════════════════════════

    ema200_1h = _f(r1.get("ema200"))
    ema200_4h = _f(r4.get("ema200"))
    ema50_1d  = _f(rd.get("ema50"))
    ema20_1h  = _f(r1.get("ema20"))
    ema50_1h  = _f(r1.get("ema50"))

    if ema200_1h > 0:
        if price > ema200_1h: long_pts  += 0.8; reasons_l.append("Price > EMA200(1h)")
        else:                  short_pts += 0.8; reasons_s.append("Price < EMA200(1h)")

    if ema200_4h > 0:
        if price > ema200_4h: long_pts  += 1.4; reasons_l.append("Price > EMA200(4h)")
        else:                  short_pts += 1.4; reasons_s.append("Price < EMA200(4h)")

    if ema50_1d > 0:
        if price > ema50_1d:  long_pts  += 1.6; reasons_l.append("Price > EMA50(Daily)")
        else:                  short_pts += 1.6; reasons_s.append("Price < EMA50(Daily)")

    # EMA 20/50 cross on 1h (shorter-term momentum alignment)
    if ema20_1h > 0 and ema50_1h > 0:
        if ema20_1h > ema50_1h: long_pts  += 0.5; reasons_l.append("EMA20 > EMA50(1h)")
        else:                    short_pts += 0.5; reasons_s.append("EMA20 < EMA50(1h)")

    # ── Trend INITIATION crossovers — LEADING signals ──────────────────────
    # Static EMA alignment = lagging (move already happened)
    # Crossover THIS bar = trend just starting = highest edge entry point
    try:
        _rp       = df1h.iloc[i-1]
        _e20p     = _f(_rp.get("ema20"));   _e50p = _f(_rp.get("ema50"))
        _cp       = _f(_rp.get("Close"));   _rp_rsi = _f(_rp.get("rsi"), 50)
        _adx_p    = _f(_rp.get("adx"), 0);  _vr_now = _f(r1.get("vol_ratio"), 1.0)
        _rsi_now  = _f(r1.get("rsi"), 50);  _adx_now = _f(r1.get("adx"), 0)

        # EMA20/50 golden cross THIS bar + volume confirmation = trend flip
        if _e20p > 0 and _e50p > 0 and ema20_1h > 0 and ema50_1h > 0:
            if _e20p < _e50p and ema20_1h > ema50_1h and _vr_now > 1.0:
                long_pts  += 2.5; long_confirms  += 1
                reasons_l.append("🔥 EMA20/50 golden cross")
            if _e20p > _e50p and ema20_1h < ema50_1h and _vr_now > 1.0:
                short_pts += 2.5; short_confirms += 1
                reasons_s.append("🔥 EMA20/50 death cross")

        # Price crosses EMA200(1h) THIS bar = major structural flip
        if ema200_1h > 0 and _cp > 0:
            if _cp < ema200_1h and price > ema200_1h:
                long_pts  += 2.0; long_confirms  += 1
                reasons_l.append("🔥 Price crossed above EMA200")
            if _cp > ema200_1h and price < ema200_1h:
                short_pts += 2.0; short_confirms += 1
                reasons_s.append("🔥 Price crossed below EMA200")

        # RSI crosses 50 THIS bar = momentum regime flip
        if _rp_rsi < 50 and _rsi_now >= 50:
            long_pts  += 1.2; long_confirms  += 1
            reasons_l.append("🔥 RSI crossed 50 up")
        if _rp_rsi > 50 and _rsi_now <= 50:
            short_pts += 1.2; short_confirms += 1
            reasons_s.append("🔥 RSI crossed 50 down")

        # ADX crosses 25 THIS bar = trend JUST starting (best entry window)
        if _adx_p < 25 and _adx_now >= 25:
            long_pts  += 1.5; long_confirms  += 1
            short_pts += 1.5; short_confirms += 1
            reasons_l.append("🔥 ADX crossed 25 (trend start)")
            reasons_s.append("🔥 ADX crossed 25 (trend start)")
    except:
        pass

    # Ichimoku Cloud
    sa1 = _f(r1.get("senkou_a"), None)
    sb1 = _f(r1.get("senkou_b"), None)
    above_cloud = below_cloud = False
    if sa1 and sb1 and sa1 > 0 and sb1 > 0:
        cloud_top = max(sa1, sb1); cloud_bot = min(sa1, sb1)
        if price > cloud_top:
            above_cloud = True
            long_pts  += 1.0; reasons_l.append("Above Kumo cloud")
        elif price < cloud_bot:
            below_cloud = True
            short_pts += 1.0; reasons_s.append("Below Kumo cloud")
        # inside cloud = no point awarded (ambiguous)

    # ════════════════════════════════════════════
    # GATE 2 — CONFIRMATION  (only fires when condition is met)
    # Each indicator that fires adds to confirms count
    # ════════════════════════════════════════════

    # RSI
    rsi1h = _f(r1.get("rsi"), 50.0)
    rsi4h = _f(r4.get("rsi"), 50.0)
    if rsi1h > 50 and rsi4h > 50:
        long_pts += 0.8; long_confirms += 1; reasons_l.append(f"RSI bullish {rsi1h:.0f} (1h+4h)")
    elif rsi1h < 50 and rsi4h < 50:
        short_pts += 0.8; short_confirms += 1; reasons_s.append(f"RSI bearish {rsi1h:.0f} (1h+4h)")
    if rsi1h < 38:
        long_pts += 0.5; long_confirms += 1; reasons_l.append(f"RSI oversold {rsi1h:.0f}")
    elif rsi1h > 62:
        short_pts += 0.5; short_confirms += 1; reasons_s.append(f"RSI overbought {rsi1h:.0f}")

    # MACD
    mh1 = _f(r1.get("macd_h")); ms1 = _f(r1.get("macd_s")); mc1 = _f(r1.get("macd"))
    mh4 = _f(r4.get("macd_h"))
    if mh1 > 0 and mc1 > ms1:
        long_pts += 0.7; long_confirms += 1; reasons_l.append("MACD bullish crossover(1h)")
    elif mh1 < 0 and mc1 < ms1:
        short_pts += 0.7; short_confirms += 1; reasons_s.append("MACD bearish crossover(1h)")
    if mh4 > 0:
        long_pts += 0.4; long_confirms += 1; reasons_l.append("MACD hist positive(4h)")
    elif mh4 < 0:
        short_pts += 0.4; short_confirms += 1; reasons_s.append("MACD hist negative(4h)")

    # Stochastic RSI
    sk = _f(r1.get("stoch_k"), 50.0); sd = _f(r1.get("stoch_d"), 50.0)
    if sk > sd and sk < 80 and sk > 20:
        long_pts += 0.6; long_confirms += 1; reasons_l.append(f"StochRSI bullish K={sk:.0f}")
    elif sk < sd and sk > 20 and sk < 80:
        short_pts += 0.6; short_confirms += 1; reasons_s.append(f"StochRSI bearish K={sk:.0f}")

    # Volume spike
    vr1h = _f(r1.get("vol_ratio"), 1.0)
    vr4h = _f(r4.get("vol_ratio"), 1.0)
    if vr1h > 1.4:
        long_pts += 0.4; short_pts += 0.4
        long_confirms += 1; short_confirms += 1
        reasons_l.append(f"Volume spike {vr1h:.1f}x")
        reasons_s.append(f"Volume spike {vr1h:.1f}x")
    if vr4h > 1.3:
        long_pts += 0.3; short_pts += 0.3

    # ── Volume divergence — LEADING indicator ──────────────────
    # Price up + volume down = exhaustion (smart money exiting)
    # Price down + volume down = weak sell (likely bounce)
    # Price up + volume up = genuine breakout confirmation
    try:
        _closes = df1h["Close"].iloc[max(0,i-4):i+1].values
        _vols   = df1h["Vol"].iloc[max(0,i-4):i+1].values
        if len(_closes) >= 3 and len(_vols) >= 3:
            _price_chg = (_closes[-1] - _closes[-3]) / max(_closes[-3], 1e-10)
            _vol_chg   = (_vols[-1] - _vols[-3])   / max(_vols[-3], 1e-10)
            # Bearish divergence: price rising, volume falling
            if _price_chg >  0.003 and _vol_chg < -0.20:
                long_pts  *= 0.72
                reasons_l.append("⚠️ Vol divergence (bearish)")
            # Bullish divergence: price falling, volume falling
            if _price_chg < -0.003 and _vol_chg < -0.20:
                short_pts *= 0.72
                reasons_s.append("⚠️ Vol divergence (bullish)")
            # Confirmed breakout: price up + volume surge
            if _price_chg >  0.003 and _vol_chg >  0.30:
                long_pts  += 0.9
                long_confirms += 1
                reasons_l.append(f"✅ Vol breakout confirm")
            # Confirmed breakdown
            if _price_chg < -0.003 and _vol_chg >  0.30:
                short_pts += 0.9
                short_confirms += 1
                reasons_s.append(f"✅ Vol breakdown confirm")
    except:
        pass
        reasons_l.append(f"Vol spike(4h) {vr4h:.1f}x")

    # OBV
    obv_val = _f(r1.get("obv")); obv_ema_val = _f(r1.get("obv_ema"))
    if obv_ema_val != 0:
        if obv_val > obv_ema_val:
            long_pts += 0.7; long_confirms += 1; reasons_l.append("OBV trending up")
        else:
            short_pts += 0.7; short_confirms += 1; reasons_s.append("OBV trending down")

    # ADX
    adx_val = _f(r1.get("adx")); dmp = _f(r1.get("dmp")); dmn = _f(r1.get("dmn"))
    if adx_val > 20:   # lowered from 25 — catches more trending moves
        if dmp > dmn:
            long_pts += 0.6; long_confirms += 1; reasons_l.append(f"ADX {adx_val:.0f} +DI dominant")
        else:
            short_pts += 0.6; short_confirms += 1; reasons_s.append(f"ADX {adx_val:.0f} -DI dominant")

    # Bollinger Band squeeze / expansion
    bb_pct = _f(r1.get("bb_pct"), 0.5)
    if bb_pct < 0.2:
        long_pts += 0.6; long_confirms += 1; reasons_l.append(f"BB oversold zone {bb_pct:.2f}")
    elif bb_pct > 0.8:
        short_pts += 0.6; short_confirms += 1; reasons_s.append(f"BB overbought zone {bb_pct:.2f}")

    # TTM Squeeze release
    sq_on_prev = _b(df1h.iloc[-2].get("sq_on")) if len(df1h) > 1 else False
    sq_off_cur = _b(r1.get("sq_off"))
    squeeze_firing = sq_off_cur and sq_on_prev
    if squeeze_firing:
        if mh1 > 0:
            long_pts += 1.2; long_confirms += 1; reasons_l.append("TTM Squeeze released LONG")
        else:
            short_pts += 1.2; short_confirms += 1; reasons_s.append("TTM Squeeze released SHORT")

    # Williams %R
    wr = _f(r1.get("willr"), -50.0)
    if wr < -80:
        long_pts += 0.5; long_confirms += 1; reasons_l.append(f"W%R deeply oversold {wr:.0f}")
    elif wr > -20:
        short_pts += 0.5; short_confirms += 1; reasons_s.append(f"W%R deeply overbought {wr:.0f}")

    # Candle patterns
    if _b(r1.get("bull_engulf")):
        long_pts += 0.5; long_confirms += 1; reasons_l.append("Bull engulfing candle")
    if _b(r1.get("bear_engulf")):
        short_pts += 0.5; short_confirms += 1; reasons_s.append("Bear engulfing candle")

    # ════════════════════════════════════════════
    # DECIDE DIRECTION + APPLY GATES
    # ════════════════════════════════════════════
    TRUE_MAX_PTS = 11.9   # calibrated achievable max (ADX bonus applied post-normalisation)
    MIN_CONFIRMATIONS = 2  # need at least 2 confirmation indicators to agree

    if long_pts >= short_pts:
        direction  = "LONG"
        raw_pts    = long_pts
        confirms   = long_confirms
        reasons    = reasons_l
    else:
        direction  = "SHORT"
        raw_pts    = short_pts
        confirms   = short_confirms
        reasons    = reasons_s

    # ── Momentum filter: price must be moving in signal direction ──
    # Check last 2 1h candles — are they closing in our direction?
    if len(df1h) >= 3:
        c1 = float(df1h["Close"].iloc[-1])
        c2 = float(df1h["Close"].iloc[-2])
        c3 = float(df1h["Close"].iloc[-3])
        price_rising = c1 > c2 or c2 > c3   # at least 1 of last 2 closes up
        price_falling = c1 < c2 or c2 < c3  # at least 1 of last 2 closes down
        if direction == "LONG" and not price_rising:
            return None   # stale long signal — price not cooperating
        if direction == "SHORT" and not price_falling:
            return None   # stale short signal — price not cooperating

    score = round(min(raw_pts / TRUE_MAX_PTS * 10, 10.0), 2)

    # Apply regime multiplier — RANGING reduces effective score
    score = round(score * score_regime_mult, 2)

    if score < MIN_SCORE:
        return None
    if confirms < MIN_CONFIRMATIONS:
        return None

    # Night session gate: 00:00-06:00 UTC → only score ≥ 6.5
    from datetime import datetime, timezone as _tz
    _hour = datetime.now(_tz.utc).hour
    if 0 <= _hour < 6 and score < 8.0:
        return None  # dead hours: APEX only
    # LONDON ONLY trading window (07-12 UTC)
    # Backtest proof: London AvgR=+0.078 (only profitable session)
    # NY (13-20): AvgR=-0.118, systematic stop hunting
    # Outside London: require score ≥ 8.0 (APEX only)
    if not (7 <= _hour < 12):
        if score < 8.0:
            return None  # outside London = APEX only

    # ── HTF Bias filter — only trade WITH the daily trend ────────
    htf_bias, bias_reason = get_htf_bias()
    # LONG bias → longs only
    # SHORT bias → shorts only (confirmed BTC downtrend)
    # NEUTRAL → longs only (crypto is long-biased, shorts in chop = low edge)
    if htf_bias == "SHORT" and direction == "LONG":
        return None
    if htf_bias == "LONG" and direction == "SHORT":
        return None
    if htf_bias == "NEUTRAL" and direction == "SHORT":
        return None  # no shorts in choppy/neutral market

    # ── Funding rate gate — LEADING indicator ──────────────────
    # Extreme funding = overcrowded trade about to get squeezed
    try:
        _fr = get_funding_rate(symbol)
        if direction == "LONG"  and _fr >  0.0005: return None  # longs too crowded
        if direction == "SHORT" and _fr < -0.0002: return None  # shorts too crowded
        if direction == "LONG"  and _fr >  0.0003: score = round(score * 0.85, 2)
    except:
        pass

        # ── Trend quality: reject extended / chasing entries ────────
    try:
        high_30      = float(df1d["High"].tail(30).max())
        low_30       = float(df1d["Low"].tail(30).min())
        rng_30       = high_30 - low_30
        if rng_30 > 0:
            pos_in_range = (price - low_30) / rng_30   # 0=bottom, 1=top
            adx_now      = float(df1h["ADX"].iloc[-1]) if "ADX" in df1h.columns else 25
            adx_prev     = float(df1h["ADX"].iloc[-4]) if "ADX" in df1h.columns else 25
            adx_rising   = adx_now > adx_prev + 1.0
            if direction == "LONG"  and pos_in_range > 0.88 and not adx_rising:
                return None   # price near 30d high and ADX not expanding — extended
            if direction == "SHORT" and pos_in_range < 0.12 and not adx_rising:
                return None   # price near 30d low and ADX not expanding — oversold
    except Exception:
        pass

    # ── Market Regime — adapt TP3 and risk to conditions ──────
    regime, adx, atr_mult, regime_reason = get_market_regime()

    # Per-coin ADX regime — replaces blunt global BTC regime block
    # ADX rising on THIS coin's 1h = trend is accelerating = bonus points
    adx_1h     = _f(r1.get("adx"), 0)
    adx_1h_prev= _f(df1h.iloc[-4].get("adx"), 0) if len(df1h) > 4 else adx_1h
    adx_rising  = adx_1h > adx_1h_prev + 1.0
    adx_strong  = adx_1h > 25

    if adx_strong and adx_rising:
        # Confirmed trend INITIATION — ADX accelerating = best entries
        long_pts  += 2.0; short_pts += 2.0
        long_confirms += 1; short_confirms += 1
        reasons_l.append(f"ADX rising {adx_1h:.0f}↑ (initiation)")
        reasons_s.append(f"ADX rising {adx_1h:.0f}↑ (initiation)")
    elif adx_strong:
        # Trend persisting but not accelerating — likely late entry, small bonus
        long_pts  += 0.4; short_pts += 0.4
        reasons_l.append(f"ADX strong {adx_1h:.0f} (persisting)")
        reasons_s.append(f"ADX strong {adx_1h:.0f} (persisting)")
    elif adx_1h < 15:
        # Directionless — heavy penalty
        long_pts  *= 0.60; short_pts *= 0.60

    # Macro regime: skip VOLATILE spikes, allow RANGING with penalty already applied
    # RANGING penalty — only penalise when signal goes against HTF bias
    # With-trend signals get mild penalty only (0.85x)
    # Counter-trend signals already blocked by bias filter above
    # This prevents 100% filter rate in downtrend/ranging markets
    reasons.append(f"Regime: {regime} ADX={adx:.0f}")

    # ── ATR-based levels ──
    atr = _f(r1.get("atr"))
    if atr <= 0:
        atr = price * 0.012

    # Regime-adaptive TP3:
    # TRENDING (ADX>25): full 5x ATR runner
    # RANGING  (ADX<20): no runner — exit fully at TP2
    # VOLATILE (ATR spike): smaller 3x ATR runner
    # signal_with_trend: is this signal aligned with HTF bias?
    _htf_bias_now, _ = get_htf_bias()
    signal_with_trend = (
        (direction == "LONG"  and _htf_bias_now in ("LONG",  "NEUTRAL")) or
        (direction == "SHORT" and _htf_bias_now in ("SHORT", "NEUTRAL"))
    )

    _tp3_mult = TP3_MULT
    _tp2_mult = TP2_MULT  # default — overridden for RANGING below
    if regime == "RANGING" and 0 <= _hour < 6:
        return None  # no RANGING trades during dead hours (00-06 UTC)
    elif regime == "RANGING" and signal_with_trend:
        score_regime_mult = 0.78
        _tp2_mult = 2.0   # tight TP — capture range bounce, not breakout
        _tp3_mult = 2.5
    elif regime == "RANGING" and not signal_with_trend:
        score_regime_mult = 0.65
        _tp2_mult = 2.0
        _tp3_mult = 2.5
    elif regime == "VOLATILE" and atr_mult > 2.5:
        return None
    else:
        score_regime_mult = 1.0

    # ── Structure-based SL: use nearest swing level within 2×ATR ──
    # Falls back to ATR-based if no structure found nearby
    atr_sl_long  = price - atr * SL_MULT
    atr_sl_short = price + atr * SL_MULT

    swing_lows_sl  = _fractal_lows(df1h, n=3)
    swing_highs_sl = _fractal_highs(df1h, n=3)
    max_sl_dist    = atr * 2.0   # never look further than 2×ATR for structure

    MIN_SL_PCT = 0.02  # minimum 2% SL distance — prevents noise stopouts

    if direction == "LONG":
        # Find nearest swing low BELOW price within 2×ATR
        sl_candidates = [l for l in swing_lows_sl
                         if l < price and (price - l) <= max_sl_dist
                         and (price - l) >= atr * 0.5]  # min 0.5×ATR away
        if sl_candidates:
            struct_sl = max(sl_candidates) * 0.999  # 0.1% below structure
            sl = round(struct_sl if struct_sl > atr_sl_long else atr_sl_long, 8)
        else:
            sl = round(atr_sl_long, 8)
        # Enforce minimum SL distance
        min_sl = round(price * (1 - MIN_SL_PCT), 8)
        if sl > min_sl:
            sl = min_sl  # widen SL to minimum distance
        tp1 = round(price + atr * TP1_MULT,  8)
        tp2 = round(price + atr * _tp2_mult,  8)
        tp3 = round(price + atr * _tp3_mult,  8)
    else:
        # Find nearest swing high ABOVE price within 2×ATR
        sl_candidates = [h for h in swing_highs_sl
                         if h > price and (h - price) <= max_sl_dist
                         and (h - price) >= atr * 0.5]
        if sl_candidates:
            struct_sl = min(sl_candidates) * 1.001  # 0.1% above structure
            sl = round(struct_sl if struct_sl < atr_sl_short else atr_sl_short, 8)
        else:
            sl = round(atr_sl_short, 8)
        # Enforce minimum SL distance
        min_sl = round(price * (1 + MIN_SL_PCT), 8)
        if sl < min_sl:
            sl = min_sl  # widen SL to minimum distance
        tp1 = round(price - atr * TP1_MULT,  8)
        tp2 = round(price - atr * _tp2_mult,  8)
        tp3 = round(price - atr * _tp3_mult,  8)

    risk   = abs(price - sl)
    reward = abs(tp2 - price)
    rr     = round(reward / risk, 2) if risk > 0 else 0
    if rr < MIN_RR:
        return None

    # APEX gate: score >= 8.5 requires a recent liquidity sweep
    # This ensures we only take the highest-quality SMC entries
    apex_qualified = True
    if score >= 8.5:
        # Check for sweep in last 5 candles
        sweep_recent = None
        for _sw_lookback in range(1, 6):
            _sw_slice = df1h.iloc[:-_sw_lookback] if _sw_lookback > 0 else df1h
            sweep_recent = detect_liquidity_sweep(_sw_slice, lookback=15)
            if sweep_recent:
                break
        if not sweep_recent:
            # Downgrade to ELITE instead of blocking entirely
            score = min(score, 8.4)
            apex_qualified = False

    if score >= 8.5:   confidence = "💥 APEX" + (" 🎯" if apex_qualified else "")
    elif score >= 7.0: confidence = "🔥 ELITE"
    elif score >= 6.0: confidence = "⚡ HIGH"
    elif score >= 5.0: confidence = "✅ MEDIUM"
    else:              confidence = "🔹 LOW"

    pct_24h = 0.0
    if ticker:
        try: pct_24h = round(float(ticker.get("percentage") or 0), 2)
        except: pass

    return SignalResult(
        symbol=symbol, direction=direction, score=score,
        confidence=confidence, price=price, entry=price,
        tp1=tp1, tp2=tp2, tp3=tp3, sl=sl, rr=rr, atr=round(atr, 8),
        regime=regime,
        reasons=reasons[:6],
        rsi=round(rsi1h, 1), macd_h=round(mh1, 4), adx=round(adx_val, 1),
        vol_ratio=round(vr1h, 2), bb_pct=round(bb_pct, 2), willr=round(wr, 1),
        squeeze=squeeze_firing, obv_rising=(obv_val > obv_ema_val if obv_ema_val != 0 else False),
        above_cloud=above_cloud, pct_24h=pct_24h,
    )


def pre_filter(ticker: dict) -> tuple:
    """
    Quick pre-filter before expensive OHLCV fetch.
    Returns (passes: bool, reason: str)
    Volume check guarantees liquidity — trade count removed
    as Binance doesn't reliably return it.
    """
    vol = ticker.get("quoteVolume") or 0
    pct = abs(ticker.get("percentage") or 0)

    if vol < MIN_VOLUME_USD:
        return False, f"vol ${vol/1e6:.1f}M < ${MIN_VOLUME_USD/1e6:.0f}M"
    if pct < MIN_PRICE_CHANGE:
        return False, f"move {pct:.2f}% < {MIN_PRICE_CHANGE}%"
    return True, "ok"


def _fractal_highs(df: "pd.DataFrame", n: int = 2) -> list:
    """
    Return list of fractal high prices from df.
    A fractal high at index i: df.High[i] > all of df.High[i-n:i] and df.High[i+1:i+n+1]
    Uses last 100 candles only for performance.
    """
    highs = []
    data  = df["High"].values[-100:]
    for i in range(n, len(data) - n):
        if all(data[i] > data[i-j] for j in range(1, n+1)) and            all(data[i] > data[i+j] for j in range(1, n+1)):
            highs.append(float(data[i]))
    return sorted(set(highs))

def _fractal_lows(df: "pd.DataFrame", n: int = 2) -> list:
    """
    Return list of fractal low prices from df.
    A fractal low at index i: df.Low[i] < all of df.Low[i-n:i] and df.Low[i+1:i+n+1]
    """
    lows = []
    data = df["Low"].values[-100:]
    for i in range(n, len(data) - n):
        if all(data[i] < data[i-j] for j in range(1, n+1)) and            all(data[i] < data[i+j] for j in range(1, n+1)):
            lows.append(float(data[i]))
    return sorted(set(lows))


_DEBUG_COIN = "BTC/USDT"  # print full trace for this coin each cycle

def analyse_one(sym: str, ticker: dict) -> Optional["SignalResult"]:
    """
    Full pipeline for one symbol.
    Layers: pre-filter → session mult → indicators → SMC (FVG/sweep/OB)
    """
    passes, reason = pre_filter(ticker)
    if not passes:
        return None  # pre_filter blocked

    session_name, session_mult = get_session()

    # ── Late-night session gate ──────────────────────────────
    # Between 00:00–06:00 UTC (dead zone), only ELITE signals (≥7.0) allowed
    # This avoids low-liquidity noise trades while you sleep

    df1h = fetch_ohlcv(sym, "1h", 200)
    if df1h is None:
        return None
    df4h = fetch_ohlcv(sym, "4h", 150)
    df1d = fetch_ohlcv(sym, "1d", 100)
    if df4h is None or df1d is None:
        return None

    try:
        df1h = enrich(df1h)
        df4h = enrich(df4h)
        df1d = enrich(df1d)

        result = score_symbol(sym, df1h, df4h, df1d, ticker)
        if result is None:
            return None

        # ── Session score multiplier ──────────────────────────────
        result.score = round(min(result.score * session_mult, 10.0), 2)
        if sym == _DEBUG_COIN:
            print(f"  [DEBUG] {sym}: after session mult ({session_name} x{session_mult}): score={result.score}")

        # Re-check MIN_SCORE after session mult — DEAD session (0.8x) can drop below threshold
        if result.score < MIN_SCORE:
            return None

        # ── SMC confluence bonuses ────────────────────────────────
        sweep   = detect_liquidity_sweep(df1h, lookback=15)
        ob      = detect_order_block(df1h, lookback=40)
        fvgs    = find_fvgs(df1h, lookback=30)

        sweep_bonus = 0.0
        ob_bonus    = 0.0
        fvg_used    = False

        if sweep:
            if result.direction == "LONG"  and sweep["type"] == "BULL_SWEEP":
                sweep_bonus = 1.2
                result.reasons.insert(0, f"\u26a1 Liq sweep LONG (wick {sweep['wick_pct']}%)")
            elif result.direction == "SHORT" and sweep["type"] == "BEAR_SWEEP":
                sweep_bonus = 1.2
                result.reasons.insert(0, f"\u26a1 Liq sweep SHORT (wick {sweep['wick_pct']}%)")

        if ob:
            ob_dist = abs(ob["mid"] - result.entry) / result.entry * 100
            if ob_dist < 1.5:
                if result.direction == "LONG"  and ob["type"] == "BULL_OB":
                    ob_bonus = 0.6
                    result.reasons.append(f"\U0001f4e6 Bullish OB @ {fmt_price(ob['mid'])}")
                elif result.direction == "SHORT" and ob["type"] == "BEAR_OB":
                    ob_bonus = 0.6
                    result.reasons.append(f"\U0001f4e6 Bearish OB @ {fmt_price(ob['mid'])}")

        result.score = round(min(result.score + sweep_bonus + ob_bonus, 10.0), 2)

        # ── Structure-anchored TPs ────────────────────────────────
        # Priority: 1) Fractal swing high/low  2) FVG midpoint  3) ATR fallback
        swing_highs = _fractal_highs(df1h, n=2)  # proper fractal detection
        swing_lows  = _fractal_lows(df1h,  n=2)
        risk        = abs(result.entry - result.sl)

        if result.direction == "LONG" and swing_highs:
            # Nearest fractal high ABOVE entry with min 1.5R
            candidates = sorted([h for h in swing_highs if h > result.entry * 1.003])
            for sh in candidates:
                rr = (sh - result.entry) / risk if risk > 0 else 0
                if rr >= 1.5:
                    result.tp2 = round(sh, 8)
                    result.tp3 = round(sh * 1.015, 8)  # TP3 = 1.5% beyond swing
                    result.reasons.append("🎯 TP = fractal resistance")
                    break

        elif result.direction == "SHORT" and swing_lows:
            # Nearest fractal low BELOW entry with min 1.5R
            candidates = sorted([l for l in swing_lows if l < result.entry * 0.997],
                                 reverse=True)
            for sl_sw in candidates:
                rr = (result.entry - sl_sw) / risk if risk > 0 else 0
                if rr >= 1.5:
                    result.tp2 = round(sl_sw, 8)
                    result.tp3 = round(sl_sw * 0.985, 8)
                    result.reasons.append("🎯 TP = fractal support")
                    break

        # FVG refinement on top of swing target
        tp2_fvg, tp3_fvg = get_fvg_tp(
            fvgs, result.direction, result.entry, result.tp2, result.tp3,
            result.sl
        )
        if tp2_fvg != result.tp2:
            fvg_used   = True
            result.tp2 = tp2_fvg
            result.tp3 = tp3_fvg
            result.reasons.append("🎯 TP2 = FVG midpoint")

        # ── Rebuild R/R with new TP2 ──────────────────────────────
        risk   = abs(result.entry - result.sl)
        reward = abs(result.tp2   - result.entry)
        result.rr = round(reward / risk, 2) if risk > 0 else result.rr

        # Recheck MIN_RR with FVG-adjusted TP
        if result.rr < MIN_RR:
            if sym == _DEBUG_COIN:
                print(f"  [DEBUG] {sym}: failed RR check: {result.rr} < {MIN_RR}")
            return None

        # ── Final confidence label ────────────────────────────────
        if result.score >= 8.0:   result.confidence = "\U0001f4a5 APEX"
        elif result.score >= 7.0: result.confidence = "\U0001f525 ELITE"
        elif result.score >= 5.5: result.confidence = "\u26a1 HIGH"
        else:                      result.confidence = "\U0001f539 BASE"

        result.reasons = result.reasons[:6]

        _tick = "v"
        _dash = "-"
        print(f"  [*]  {sym} {result.direction} score={result.score:.1f} "
              f"{session_name}({session_mult}x) "
              f"sweep={_tick if sweep_bonus else _dash} "
              f"ob={_tick if ob_bonus else _dash} "
              f"fvg={_tick if fvg_used else _dash}")
        return result

    except Exception as e:
        print(f"  \u26a0  {sym} analysis error: {type(e).__name__}: {e}")
        return None



# ══════════════════════════════════════════════════════
#  POSITION SIZING ENGINE
# ══════════════════════════════════════════════════════
def vol_regime(atr_pct: float) -> str:
    if atr_pct < 1.0:  return "LOW"
    if atr_pct < 3.0:  return "NORM"
    return "HIGH"

def calc_position(sig) -> dict:
    tier_label, risk_mult = "\U0001f539 BASE", 1.0
    lev_low, lev_norm, lev_high = 8, 5, 3
    for min_score, rm, ll, ln, lh, label in SIGNAL_TIERS:
        if sig.score >= min_score:
            tier_label, risk_mult = label, rm
            lev_low, lev_norm, lev_high = ll, ln, lh
            break
    price   = sig.price if sig.price > 0 else 1.0
    atr     = sig.atr   if sig.atr   > 0 else price * 0.015
    atr_pct = (atr / price) * 100
    regime  = vol_regime(atr_pct)
    lev_map = {"LOW": lev_low, "NORM": lev_norm, "HIGH": lev_high}
    leverage = min(lev_map[regime], MAX_LEVERAGE)
    risk_usd = min(ACCOUNT_SIZE * RISK_PER_TRADE * risk_mult, ACCOUNT_SIZE * 0.025)
    sl_frac  = (atr_pct / 100) * SL_MULT
    notional = min(risk_usd / sl_frac if sl_frac > 0 else 0, ACCOUNT_SIZE * leverage)
    margin   = notional / leverage if leverage > 0 else 0
    return {
        "tier":          tier_label,
        "regime":        regime,
        "leverage":      leverage,
        "notional":      round(notional, 2),
        "margin_usd":    round(margin, 2),
        "risk_usd":      round(risk_usd, 2),
        "risk_pct":      round(risk_usd / ACCOUNT_SIZE * 100, 2),
        "atr_pct":       round(atr_pct, 3),
        "sl_pct":        round(sl_frac * 100, 2),
        "tp1_close_usd": round(notional * TP1_CLOSE_PCT),
        "tp2_close_usd": round(notional * TP2_CLOSE_PCT),
        "tp3_close_usd": round(notional * TP3_CLOSE_PCT),
    }


# ══════════════════════════════════════════════════════
#  MESSAGE FORMATTING
# ══════════════════════════════════════════════════════
def fmt_price(p: float) -> str:
    if p >= 1000:  return f"${p:,.2f}"
    if p >= 1:     return f"${p:.4f}"
    if p >= 0.01:  return f"${p:.5f}"
    return f"${p:.8f}"

def format_signal_msg(s, rank: int, total: int) -> str:
    """Compact one-liner signal — bot handles the rest."""
    arrow = "📈" if s.direction == "LONG" else "📉"
    conf  = getattr(s, "confidence", "")
    sess  = getattr(s, "session", "")
    regime = getattr(s, "regime", "")
    regime_icon = "📈" if regime == "TRENDING" else ("⚡" if regime == "VOLATILE" else "↔️")
    sl_pct   = abs(s.entry - s.sl)  / s.entry * 100
    tp2_pct  = abs(s.entry - s.tp2) / s.entry * 100
    rank_str = f" #{rank}/{total}" if total > 1 else ""
    # Show top 3 reasons (skip Regime line)
    top_reasons = [r for r in (s.reasons or []) if not r.startswith("Regime")][:3]
    reasons_str = "  ·  ".join(top_reasons) if top_reasons else ""
    ml_str = ""
    _prob  = getattr(s, "_ml_prob", -1.0)
    if _prob >= 0:
        bar = "█" * int(_prob * 10) + "░" * (10 - int(_prob * 10))
        ml_str = f"\n🧠 ML: <b>{_prob:.0%}</b> win-prob  {bar}"

    return (
        f"{arrow} <b>{s.direction} {s.symbol}</b> {conf}{rank_str}\n"
        f"Score <b>{s.score:.1f}</b> · R/R <b>{s.rr:.1f}×</b> · {regime_icon} {regime}\n"
        f"Entry <b>{fmt_price(s.entry)}</b>\n"
        f"🛑 SL {fmt_price(s.sl)} (-{sl_pct:.1f}%)\n"
        f"🎯 TP1 {fmt_price(s.tp1)} · TP2 {fmt_price(s.tp2)} (+{tp2_pct:.1f}%)"
        f"{ml_str}\n"
        f"<i>{reasons_str}</i>"
    )


# ══════════════════════════════════════════════════════
#  MARKET REGIME DETECTOR
#  Trending  → ADX > 25 on BTC daily → full TP3, normal leverage
#  Ranging   → ADX < 20 on BTC daily → TP2 as final target, lower leverage
#  Volatile  → ATR spike > 2x normal → reduce size, tighter SL
#  Updated every hour alongside HTF bias
# ══════════════════════════════════════════════════════

_regime_cache = {"regime": "RANGING", "adx": 0.0, "atr_mult": 1.0,
                 "ts": 0.0, "reason": "initialising"}
_REGIME_TTL   = 3600

def get_market_regime() -> tuple:
    """
    Returns (regime, adx, atr_multiplier, reason)
    regime: "TRENDING" | "RANGING" | "VOLATILE"
    """
    global _regime_cache
    if time.time() - _regime_cache["ts"] < _REGIME_TTL:
        return (_regime_cache["regime"], _regime_cache["adx"],
                _regime_cache["atr_mult"], _regime_cache["reason"])
    try:
        df = fetch_ohlcv("BTC/USDT", "1d", 50)
        if df is None or len(df) < 30:
            return "RANGING", 0.0, 1.0, "insufficient data"

        df = enrich(df)

        # ADX from last candle
        adx   = float(df.iloc[-1].get("adx", 0) or 0)

        # ATR ratio: current ATR vs 20-day average ATR
        atrs  = df["atr"].dropna().tail(20)
        avg_atr = float(atrs.mean()) if len(atrs) > 5 else 0
        cur_atr = float(df.iloc[-1].get("atr", avg_atr) or avg_atr)
        atr_mult = cur_atr / avg_atr if avg_atr > 0 else 1.0

        # Classify regime
        if atr_mult > 2.0:
            regime = "VOLATILE"
            reason = f"ATR spike {atr_mult:.1f}x normal — reducing size"
        elif adx > 25:
            regime = "TRENDING"
            reason = f"ADX={adx:.0f} strong trend — full TP3 active"
        else:
            regime = "RANGING"
            reason = f"ADX={adx:.0f} choppy — TP2 is final target"

        _regime_cache = {"regime": regime, "adx": adx,
                         "atr_mult": atr_mult, "ts": time.time(),
                         "reason": reason}
        print(f"  [REGIME] {regime} — {reason}")
        return regime, adx, atr_mult, reason

    except Exception as e:
        print(f"  [REGIME] Error: {e}")
        return "RANGING", 0.0, 1.0, str(e)


# ══════════════════════════════════════════════════════
#  HTF BIAS — Daily trend filter (Craig's #1 edge)
#  Only trade in the direction the market is trending
# ══════════════════════════════════════════════════════

_htf_bias_cache     = {"bias": "NEUTRAL", "ts": 0.0, "reason": ""}
_HTF_BIAS_TTL       = 14400  # re-check every 4h (matches 4h candle structure)

def get_htf_bias() -> tuple[str, str]:
    """
    4h swing structure bias — updates every 4h.
    Looks at last 3 swing highs and lows on BTC 4h chart.
    Higher highs + higher lows = LONG bias (uptrend structure)
    Lower highs + lower lows  = SHORT bias (downtrend structure)
    Mixed = NEUTRAL
    Much more responsive than daily EMA — reflects current momentum.
    """
    global _htf_bias_cache
    if time.time() - _htf_bias_cache["ts"] < _HTF_BIAS_TTL:
        return _htf_bias_cache["bias"], _htf_bias_cache["reason"]

    try:
        df = fetch_ohlcv("BTC/USDT", "4h", 60)
        if df is None or len(df) < 30:
            return "NEUTRAL", "insufficient BTC data"

        highs = df["High"].values
        lows  = df["Low"].values

        # Find last 3 swing highs (local maxima over 3-bar window)
        swing_highs = []
        swing_lows  = []
        for i in range(3, len(highs) - 1):
            if highs[i] > highs[i-1] and highs[i] > highs[i-2] and highs[i] > highs[i+1]:
                swing_highs.append(float(highs[i]))
            if lows[i] < lows[i-1] and lows[i] < lows[i-2] and lows[i] < lows[i+1]:
                swing_lows.append(float(lows[i]))

        # Need at least 2 of each
        if len(swing_highs) < 2 or len(swing_lows) < 2:
            return "NEUTRAL", "insufficient swing points"

        # Use last 3 swings
        sh = swing_highs[-3:] if len(swing_highs) >= 3 else swing_highs
        sl = swing_lows[-3:]  if len(swing_lows)  >= 3 else swing_lows

        # Higher highs AND higher lows = uptrend
        hh = all(sh[i] > sh[i-1] for i in range(1, len(sh)))
        hl = all(sl[i] > sl[i-1] for i in range(1, len(sl)))
        # Lower highs AND lower lows = downtrend
        lh = all(sh[i] < sh[i-1] for i in range(1, len(sh)))
        ll = all(sl[i] < sl[i-1] for i in range(1, len(sl)))

        price = float(df["Close"].iloc[-1])

        if hh and hl:
            bias   = "LONG"
            reason = f"BTC 4h: HH+HL structure — uptrend ({_fmt_p(price)})"
        elif lh and ll:
            bias   = "SHORT"
            reason = f"BTC 4h: LH+LL structure — downtrend ({_fmt_p(price)})"
        elif hh or hl:
            bias   = "LONG"
            reason = f"BTC 4h: partial bullish structure ({_fmt_p(price)})"
        elif lh or ll:
            bias   = "SHORT"
            reason = f"BTC 4h: partial bearish structure ({_fmt_p(price)})"
        else:
            bias   = "NEUTRAL"
            reason = f"BTC 4h: mixed structure — no clear bias ({_fmt_p(price)})"

        _htf_bias_cache = {"bias": bias, "ts": time.time(), "reason": reason}
        print(f"  [BIAS] {bias} — {reason}")
        return bias, reason

    except Exception as e:
        print(f"  [BIAS] Error: {e}")
        return "NEUTRAL", str(e)


class Scanner:
    def __init__(self):
        self.universe:       list[tuple]      = []
        self.alert_history:  dict[str, float] = {}
        self.last_refresh:   float            = 0
        self.last_heartbeat: float            = 0
        self.last_news_warn:     float = 0   # last warn message sent
        self.last_news_blackout: float = 0   # last blackout message sent
        self.news_event_key:     str   = ''  # which event we last warned about
        self.cycle:          int              = 0
        self.stats = {"scanned": 0, "filtered": 0, "signals": 0, "alerts_sent": 0}

    # ── symbol list ──────────────────────────────
    def _refresh_universe(self):
        try:
            new_universe = load_top_symbols(TOP_N_COINS)
            if new_universe:
                self.universe     = new_universe
                self.last_refresh = time.time()
                self._universe_fail_count = 0
            else:
                raise ValueError("Empty universe returned")
        except Exception as e:
            self._universe_fail_count = getattr(self, "_universe_fail_count", 0) + 1
            wait = min(60 * self._universe_fail_count, 300)  # up to 5min backoff
            print(f"Universe refresh error (attempt {self._universe_fail_count}): {e}")
            print(f"Backing off {wait}s before retry...")
            time.sleep(wait)

    def _maybe_refresh_universe(self):
        if not self.universe or (time.time() - self.last_refresh) > SYMBOL_REFRESH:
            self._refresh_universe()
        else:
            # Still update tickers in-place (cheap — uses cache)
            tickers = get_all_tickers()
            self.universe = [
                (sym, tickers.get(sym, t)) for sym, t in self.universe
            ]

    # ── dedup ────────────────────────────────────
    def _is_dup(self, sym: str, direction: str, score: float = 0.0) -> bool:
        key       = f"{sym}:{direction}"
        last_ts   = self.alert_history.get(key, 0)
        last_score= self.alert_history.get(f"{key}:score", 0)
        in_cooldown = (time.time() - last_ts) < ALERT_COOLDOWN
        if not in_cooldown:
            return False
        # Allow through if new score is significantly higher than last alert
        if score >= last_score + 1.5:
            return False  # upgrade — always take a much better signal
        return True

    def _mark(self, sym: str, direction: str, score: float = 0.0):
        key = f"{sym}:{direction}"
        self.alert_history[key]              = time.time()
        self.alert_history[f"{key}:score"] = score

    # ── heartbeat ────────────────────────────────
    def _heartbeat(self):
        ts  = datetime.now(timezone.utc).strftime("%H:%M UTC")
        # Use per-cycle stats (reset after each heartbeat to avoid huge numbers)
        pf  = self.stats["filtered"]
        sc  = self.stats["scanned"]
        pct = f"{pf/sc*100:.0f}%" if sc else "—"
        halted, halt_r = guard.is_halted()
        open_risk  = guard.open_risk_pct()
        open_count = len(_trade_executor.active_trades) if _EXECUTOR_AVAILABLE and _trade_executor else 0
        news_state, _ = guard.news_status()
        halt_str  = f"\n🚨 HALTED: {halt_r}" if halted else ""
        news_str  = f"\n⏰ News {news_state.upper()}" if news_state != "clear" else ""
        # ML stats
        ml_str = ""
        if _ML_AVAILABLE and _ml_model and _ml_model.ready:
            ml_str = f"\n🧠 ML: v{_ml_model.version} ready"
        elif _ML_AVAILABLE:
            try:
                from ml_data_store import get_stats as _ml_stats
                _s = _ml_stats()
                _need = max(0, 60 - (_s.get("total",0) - _s.get("open",0)))
                ml_str = f"\n🧠 ML: collecting data ({_need} more trades needed)"
            except Exception:
                ml_str = "\n🧠 ML: initialising"

        msg = (
            f"\U0001f493 <b>Scanner Heartbeat</b>  [{ts}]\n"
            f"Universe: {len(self.universe)} coins · Cycle #{self.cycle}\n"
            f"Filtered: {pct} ({pf}/{sc})\n"
            f"Signals: {self.stats['signals']}  Executed: {self.stats['alerts_sent']}\n"
            f"Open positions: <b>{open_count}</b> / {MAX_OPEN_POSITIONS} · Risk: <b>{open_risk:.1f}%</b> / {MAX_OPEN_RISK_PCT*100:.0f}%\n"
            f"Daily P&L: {guard.daily_pnl_pct:+.1f}% / -{DAILY_LOSS_LIMIT*100:.0f}% limit"
            f"{ml_str}{halt_str}{news_str}"
        )
        send_telegram(msg, silent=True)
        self.last_heartbeat = time.time()
        # Reset cumulative stats after each heartbeat
        self.stats = {"scanned": 0, "filtered": 0, "signals": 0, "alerts_sent": 0}

    # ── one full cycle ────────────────────────────
    def run_cycle(self):
        self.cycle += 1
        self._maybe_refresh_universe()

        universe = list(self.universe)   # snapshot for this cycle

        # If universe empty, skip scan but still send heartbeat
        if not universe:
            print(f"  ⚠️ Cycle #{self.cycle}: universe empty — skipping scan")
            if time.time() - self.last_heartbeat > HEARTBEAT_EVERY:
                self._heartbeat()
            time.sleep(30)  # wait 30s before retrying
            return

        t0       = time.time()
        signals  = []
        scanned  = 0
        filtered = 0

        # Concurrent analysis across all qualifying coins
        # Debug: count how many pass pre_filter
        _pf_pass = sum(1 for _, t in universe if pre_filter(t)[0])
        if _pf_pass == 0 and len(universe) > 0:
            print(f"  ⚠️  ALL {len(universe)} coins blocked by pre_filter")
            # Show why first 3 fail
            for sym, t in universe[:3]:
                _, reason = pre_filter(t)
                print(f"     {sym}: {reason}")
        else:
            print(f"  ✅  {_pf_pass}/{len(universe)} coins pass pre_filter")

        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            futures = {
                pool.submit(analyse_one, sym, ticker): sym
                for sym, ticker in universe
            }
            for fut in as_completed(futures):
                sym = futures[fut]
                scanned += 1
                try:
                    result = fut.result()
                    if result is None:
                        filtered += 1
                    else:
                        signals.append(result)
                except Exception as e:
                    filtered += 1
                    print(f"  ⚠  {sym} future error: {e}")

        elapsed = time.time() - t0

        # Update stats
        self.stats["scanned"]  += scanned
        self.stats["filtered"] += filtered
        self.stats["signals"]  += len(signals)

        # ML probability ranking — replaces pure score ranking
        # If model ready: rank by P(win_tp2+), else rank by score
        if _ML_AVAILABLE and _ml_model and _ml_model.ready:
            probs = _ml_model.predict_batch(signals)
            for sig, prob in zip(signals, probs):
                sig._ml_prob = prob   # attach for later recording
            # Sort by ML probability — this is the key improvement
            signals.sort(key=lambda s: getattr(s, "_ml_prob", -1.0), reverse=True)
            if signals:
                top_prob = getattr(signals[0], "_ml_prob", -1)
                print(f"  [ML] Ranked {len(signals)} signals by win-prob. "
                      f"Top: {signals[0].symbol} p={top_prob:.2f}")
        else:
            # Fallback: score-based ranking
            signals.sort(key=lambda s: s.score, reverse=True)

        # Deduplicate and send
        new_alerts = [s for s in signals if not self._is_dup(s.symbol, s.direction, s.score)]
        if signals and not new_alerts:
            print(f"  [DUP] All {len(signals)} signals filtered as duplicates")

        # Console summary
        passed = scanned - filtered
        print(
            f"  Cycle #{self.cycle}: {scanned} coins | "
            f"{passed} passed filter | "
            f"{len(signals)} signals | "
            f"{len(new_alerts)} new alerts | "
            f"{elapsed:.1f}s"
        )

        # ── Guard checks before sending signals ──────────────

        # Guard 1: Daily loss limit
        halted, halt_reason = guard.is_halted()
        if halted:
            print(f"  🚨 HALTED: {halt_reason} — suppressing all signals")
            if time.time() - self.last_heartbeat > HEARTBEAT_EVERY:
                self._heartbeat()
            return

        # Guard 2: News blackout / warning — send ONCE, then stay silent
        news_state, news_msg = guard.news_status()

        # Extract a unique key for the current event (label + hour)
        # so the same event doesn't re-alert across cycles
        now_utc  = datetime.now(timezone.utc)
        event_key = f"{now_utc.strftime('%Y-%m-%d-%H')}-{news_state}"

        if news_state == "blackout":
            # Only send the blackout message once per event window
            if self.news_event_key != event_key:
                send_telegram(news_msg)
                self.news_event_key    = event_key
                self.last_news_blackout = time.time()
                print(f"  🚫 NEWS BLACKOUT sent — suppressing signals silently until clear")
            else:
                print(f"  🚫 NEWS BLACKOUT active (silent)")
            if time.time() - self.last_heartbeat > HEARTBEAT_EVERY:
                self._heartbeat()
            return
        elif news_state == "warn":
            # Only send the warning once per event window
            if self.news_event_key != event_key:
                send_telegram(news_msg)
                self.news_event_key = event_key
                self.last_news_warn = time.time()
                print(f"  ⏰ News warning sent once — will not repeat until new event")
        elif news_state == "clear" and "blackout" in self.news_event_key:
            # Event has passed — reset and notify once that trading resumes
            send_telegram(
                "✅ <b>News window cleared</b>\n"
                "Signal scanning resumed."
            )
            self.news_event_key = ""
            print(f"  ✅ News window cleared — signals resuming")

        # Guard 3: Sync open_trades directly from executor's active_trades
        # executor.active_trades IS the source of truth — no separate sync needed
        if _EXECUTOR_AVAILABLE and _trade_executor is not None:
            with _trade_executor._lock:
                executor_syms = set(_trade_executor.active_trades.keys())
            # Remove guard entries not in executor
            for s in list(guard.open_trades.keys()):
                if s not in executor_syms:
                    guard.remove_trade(s)
            # Add executor entries missing from guard
            for s in executor_syms:
                if s not in guard.open_trades:
                    t = _trade_executor.active_trades.get(s)
                    direction = t.direction if t else "LONG"
                    guard.add_trade(s, RISK_PER_TRADE * 100, direction)

        over_risk, risk_msg = guard.check_open_risk()
        if over_risk:
            print(f"  ⚠️  Max open risk reached — suppressing new signals")
            # Send warning ONCE only — tracked by flag
            if not getattr(self, '_risk_warned', False):
                send_telegram(risk_msg)
                self._risk_warned = True
            if time.time() - self.last_heartbeat > HEARTBEAT_EVERY:
                self._heartbeat()
            return
        else:
            # Reset flag when risk clears
            self._risk_warned = False

        # ── Execute TOP 2 signals only ──────────────────────────
        # Full universe scanned and ranked — only best 2 executed per cycle
        # Quality over quantity — executor enforces the 5-position hard cap
        MAX_TRADES_PER_CYCLE = 2
        executed_this_cycle  = 0

        if new_alerts:
            scores = ', '.join(f"{s.symbol}({s.score:.1f})" for s in new_alerts[:5])
            print(f"  [RANK] {len(new_alerts)} signals — top: {scores}")

        for i, sig in enumerate(new_alerts, 1):
            if executed_this_cycle >= MAX_TRADES_PER_CYCLE:
                print(f"  [RANK] Max {MAX_TRADES_PER_CYCLE} trades per cycle reached — skipping remaining")
                break
            pos = calc_position(sig)
            base = sig.symbol.split("/")[0]

            # Guard 4: Per-signal — check adding this trade won't breach open risk
            projected_risk = guard.open_risk_pct() + pos["risk_pct"]
            if projected_risk > MAX_OPEN_RISK_PCT * 100 * 1.5:
                print(f"  ⚠️  {sig.symbol} skipped — would breach open risk cap")
                continue  # no TG notification

            # Guard 5: Correlation filter — max 1 per correlated group
            open_bases = {s.split("/")[0] for s in guard.open_trades.keys()}
            corr_blocked = False
            for grp in CORR_GROUPS:
                if base in grp and grp & open_bases:
                    already = grp & open_bases
                    print(f"  ⚠️  {sig.symbol} skipped — correlated with open {already}")
                    corr_blocked = True
                    break
            if corr_blocked:
                continue
            send_telegram(format_signal_msg(sig, i, len(new_alerts[:MAX_TRADES_PER_CYCLE])))
            self._mark(sig.symbol, sig.direction, sig.score)
            self.stats["alerts_sent"] += 1  # count only actually dispatched signals
            # Record to ML data store for future training
            if _ML_AVAILABLE:
                try:
                    _ml_prob = getattr(sig, "_ml_prob", -1.0)
                    _ml_ver  = _ml_model.version if _ml_model else "none"
                    _trade_id = ml_record_signal(sig, ml_prob=_ml_prob,
                                                  ml_version=_ml_ver)
                    sig._db_id = _trade_id  # pass to executor
                except Exception as _ml_e:
                    print(f"  [ML] Record error: {_ml_e}")
            # Auto-execute on Bitget if credentials configured
            if _EXECUTOR_AVAILABLE and _trade_executor is not None:
                try:
                    print(f"  [EX] Calling on_signal for {sig.symbol}")
                    sig._db_id = getattr(sig, "_db_id", None)
                    _executed = _trade_executor.on_signal(sig)
                    if _executed:
                        print(f"  [EX] Trade auto-executed: {sig.symbol}")
                        executed_this_cycle += 1
                    else:
                        print(f"  [EX] Trade skipped: {sig.symbol}")
                except Exception as _ex:
                    print(f"  [EX] Executor error: {_ex}")
                    send_telegram(f"⚠️ Executor error on {sig.symbol}:\n{_ex}")
            # Register as open trade (auto-expires after 48h via cleanup)
            guard.add_trade(sig.symbol, RISK_PER_TRADE * 100, sig.direction)  # 1% per trade
            pass  # no inter-signal delay

        # Auto-cleanup stale open trades (>48h)
        stale = [sym for sym, t in guard.open_trades.items()
                 if time.time() - t["ts"] > 172800]
        for sym in stale:
            guard.remove_trade(sym)

        # Heartbeat
        if time.time() - self.last_heartbeat > HEARTBEAT_EVERY:
            self._heartbeat()

    # ── main loop ────────────────────────────────
    def run(self):
        # Get wallet balance for startup message if executor is live
        _wallet_str = ""
        if _EXECUTOR_AVAILABLE and _trade_executor is not None:
            import os as _os3
            if _os3.getenv("BITGET_API_KEY"):
                try:
                    _eq = _trade_executor.client.get_total_equity()
                    _wallet_str = f"\n\n💼 <b>Wallet: ${_eq:,.2f} USDT</b>"
                except Exception:
                    _wallet_str = "\n\n💼 Wallet: connecting..."

        send_telegram(
            f"🚀 <b>Volatility Harvester LIVE</b>"
            f"{_wallet_str}\n\n"
            f"📡 Universe: top {TOP_N_COINS} coins · ${MIN_VOLUME_USD/1e6:.0f}M+ volume\n"
            f"⚡ Threads: {WORKERS}  ·  Step: ~2s\n"
            f"🎯 Signal gate: score ≥{MIN_SCORE}/10 · R/R ≥{MIN_RR}×\n"
            f"🛡️ Risk: {RISK_PER_TRADE*100:.0f}%/trade · Daily stop: {DAILY_LOSS_LIMIT*100:.0f}%\n"
            f"🕐 Alert cooldown: {ALERT_COOLDOWN//3600}h per coin\n\n"
            f"{'🤖 Auto-execution: ENABLED (Bitget)' if _wallet_str else '📊 Signal-only mode'}"
        )

        # Force universe load on startup with retries
        print("Loading universe on startup...")
        for attempt in range(5):
            try:
                self._refresh_universe()
            except Exception as _re:
                print(f"  Universe refresh error: {_re}")
            if self.universe:
                print(f"  Universe loaded: {len(self.universe)} coins")
                break
            print(f"  Retry {attempt+1}/5 in 10s...")
            time.sleep(10)

        if not self.universe:
            send_telegram("⚠️ Universe load failed — retrying every cycle")

        while True:
            try:
                self.run_cycle()
            except KeyboardInterrupt:
                raise
            except Exception as e:
                print(f"Cycle error: {e}")
                time.sleep(5)



# ──────────────────────────────────────────────
#  ENTRY POINT
# ──────────────────────────────────────────────
if __name__ == "__main__":
    print(__doc__)
    bot = Scanner()
    try:
        bot.run()
    except KeyboardInterrupt:
        print("\nBot stopped.")
        send_telegram("🛑 <b>Scanner stopped by user.</b>")
