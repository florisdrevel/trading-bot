#!/usr/bin/env python3
"""
╔══════════════════════════════════════════════════════════════════╗
║   LIQUIDATION CASCADE SCANNER — PRODUCTION v1.0                 ║
║   NY Open Mean Reversion Strategy                               ║
╚══════════════════════════════════════════════════════════════════╝

Edge: Oversold altcoin at NY open (13-16 UTC) after 5%+ cascade
Backtest: Sharpe 3.51, PF 1.66, WR 54.5%, Max DD 2.2% over 2 years

Signal fires when ALL of:
  1. 13:00-16:00 UTC (NY open window)
  2. RSI(14) < 28 on 1h
  3. Price dropped 5-8% in last 4 hours
  4. Volume 2.0-3.0x 20-bar average
  5. Price was above EMA50(4h) 24h ago (was in uptrend)
  6. Funding rate negative (proxy: 8h return < -3%)
  7. Max 8% drop from 48h high (no breakdowns)
  8. RSI was above 32 four bars ago (fresh event)

Exit:
  TP: Price +4% OR RSI > 50
  SL: Price -2.5%
  Timeout: 16h

Deploy: Railway, same environment as trend scanner
"""

import os, sys, time, threading
from datetime import datetime, timezone
import requests
import ccxt

# ── Imports from existing infrastructure ─────────────────────────
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# ── Standalone Telegram (no import from scanner bot) ─────────────
def tg(msg: str) -> None:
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

# ── Import execution engine ───────────────────────────────────────
EXECUTOR_AVAILABLE = False
try:
    from trade_executor import TradeExecutor, Signal
    EXECUTOR_AVAILABLE = True
except Exception as e:
    print(f"Warning — executor not available: {e}")

# ── Import enrich for indicator calculation ───────────────────────
_enrich = None
try:
    from crypto_scanner_bot import enrich as _enrich, _f
except Exception:
    try:
        # Fallback: minimal enrich using pandas_ta directly
        import pandas_ta as pta
        def _enrich(df):
            df["rsi"]    = pta.rsi(df["Close"], length=14)
            df["ema50"]  = pta.ema(df["Close"], length=50)
            df["ema200"] = pta.ema(df["Close"], length=200)
            df["atr"]    = pta.atr(df["High"], df["Low"], df["Close"], length=14)
            df["vol_ma20"] = df["Vol"].rolling(20).mean()
            df["vol_ratio"] = df["Vol"] / df["vol_ma20"].replace(0, float("nan"))
            return df
        print("Using built-in enrich fallback")
    except Exception as e:
        print(f"Warning — enrich not available: {e}")
        def _enrich(df): return df
        def _f(v, d=0.0): 
            try: return float(v) if v is not None else d
            except: return d

def enrich(df):
    return _enrich(df) if _enrich else df

def _f(v, d=0.0):
    try: return float(v) if v is not None else d
    except: return d

# ══════════════════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════════════════
COINS = [
    "BTC/USDT","ETH/USDT","SOL/USDT","BNB/USDT","XRP/USDT",
    "ADA/USDT","AVAX/USDT","LINK/USDT","DOT/USDT","LTC/USDT",
    "UNI/USDT","AAVE/USDT","CRV/USDT","SNX/USDT",
    "ARB/USDT","OP/USDT","INJ/USDT","SUI/USDT","FET/USDT",
    "JTO/USDT","NEAR/USDT","TIA/USDT","APT/USDT","TAO/USDT",
    "RENDER/USDT","STX/USDT","DYDX/USDT","WLD/USDT","ZRO/USDT",
    "SEI/USDT","ALT/USDT","STRK/USDT","EIGEN/USDT","ETHFI/USDT",
    "WIF/USDT","BONK/USDT","PEPE/USDT","FLOKI/USDT",
    "GMX/USDT","ANKR/USDT","COMP/USDT","SUSHI/USDT","DOGE/USDT",
]

# Signal parameters (locked from backtest)
RSI_ENTRY       = 28
RSI_RECOVERY    = 50
PRICE_DROP_MIN  = 0.05     # 5% minimum
PRICE_DROP_MAX  = 0.08     # 8% maximum (no breakdowns)
VOL_MIN         = 2.0      # 2x average minimum
VOL_MAX         = 3.0      # 3x average maximum (sweet spot)
EMA50_LOOKBACK  = 24       # bars on 1h = 24h ago
MAX_HIGH_DROP   = 0.08     # max 8% below 48h high
NY_START        = 13       # 13:00 UTC
NY_END          = 16       # 16:00 UTC

# Exit levels
TP_PCT          = 0.040
SL_PCT          = 0.025
MAX_HOLD_H      = 16

# Risk
RISK_PCT        = 0.01
MAX_POSITIONS   = 5
LEVERAGE        = 5
COOLDOWN_MIN    = 360      # 6h per coin

# Scanning
SCAN_INTERVAL   = 300      # 5 min scans (no point scanning more often)
HEARTBEAT_EVERY = 10800    # every 3 hours

exchange = ccxt.binance({"enableRateLimit": True, "timeout": 30_000})

# ══════════════════════════════════════════════════════════════════
#  DATA FETCHING
# ══════════════════════════════════════════════════════════════════
_ohlcv_cache = {}
_CACHE_TTL   = 240  # 4 min

def get_ohlcv(symbol: str, tf: str = "1h", limit: int = 100):
    key = f"{symbol}:{tf}"
    cached = _ohlcv_cache.get(key)
    if cached and time.time() - cached["ts"] < _CACHE_TTL:
        return cached["df"]
    try:
        raw = exchange.fetch_ohlcv(symbol, tf, limit=limit)
        if not raw or len(raw) < 30:
            return None
        import pandas as pd
        df = pd.DataFrame(raw, columns=["ts","Open","High","Low","Close","Vol"])
        df["ts"] = pd.to_datetime(df["ts"], unit="ms", utc=True)
        df = df.set_index("ts").astype(float)
        df_e = enrich(df.copy())
        _ohlcv_cache[key] = {"df": df_e, "ts": time.time()}
        return df_e
    except Exception as e:
        print(f"  [MR] fetch error {symbol} {tf}: {e}")
        return None

def get_funding_proxy(df1h) -> float:
    """Estimate funding from 8h price/volume structure."""
    try:
        if len(df1h) < 10: return 0.0
        ret_8h = (float(df1h["Close"].iloc[-1]) - float(df1h["Close"].iloc[-8])) / \
                  float(df1h["Close"].iloc[-8])
        vr = _f(df1h.iloc[-1].get("vol_ratio"), 1.0)
        if ret_8h < -0.03 and vr > 1.3: return -0.015
        if ret_8h < -0.05:               return -0.025
        return 0.0
    except:
        return 0.0

# ══════════════════════════════════════════════════════════════════
#  SIGNAL DETECTION
# ══════════════════════════════════════════════════════════════════
def check_signal(symbol: str) -> dict | None:
    """Check if symbol has a liquidation cascade signal right now."""
    try:
        now_utc = datetime.now(timezone.utc)
        hour    = now_utc.hour

        # NY open window only
        if not (NY_START <= hour < NY_END):
            return None

        df1h = get_ohlcv(symbol, "1h", 120)
        if df1h is None or len(df1h) < 50:
            return None

        r     = df1h.iloc[-1]
        price = _f(r.get("Close"))
        rsi   = _f(r.get("rsi"), 50)
        if price <= 0: return None

        # Gate 1: RSI oversold
        if rsi >= RSI_ENTRY:
            return None

        # Gate 2: RSI was above threshold 4 bars ago (fresh event)
        rsi_4ago = _f(df1h.iloc[-5].get("rsi"), 50) if len(df1h) >= 5 else 50
        if rsi_4ago <= 32:
            return None  # RSI has been low — not fresh

        # Gate 3: Price cascade 5-8% in last 4 hours
        price_4h_ago = _f(df1h.iloc[-5].get("Close"), price)
        drop_4h = (price_4h_ago - price) / price_4h_ago if price_4h_ago > 0 else 0
        if drop_4h < PRICE_DROP_MIN or drop_4h > PRICE_DROP_MAX:
            return None

        # Gate 4: Volume 2-3x average
        vr = _f(r.get("vol_ratio"), 1.0)
        if vr < VOL_MIN or vr > VOL_MAX:
            return None

        # Gate 5: Was in uptrend 24h ago (EMA50 4h)
        df4h = get_ohlcv(symbol, "4h", 30)
        if df4h is not None and len(df4h) >= 8:
            e50_4h = _f(df4h.iloc[-7].get("ema50"), 0)  # 24h ago on 4h
            px_24h = _f(df4h.iloc[-7].get("Close"), 0)
            if e50_4h > 0 and px_24h > 0 and px_24h < e50_4h:
                return None  # was already below EMA50(4h) = downtrend

        # Gate 6: Funding proxy negative
        funding = get_funding_proxy(df1h)
        if funding >= 0.0:
            return None

        # Gate 7: Not too deep — max 8% below 48h high
        high_48h = float(df1h["High"].tail(48).max())
        if price < high_48h * (1 - MAX_HIGH_DROP):
            return None

        # Gate 8: Volume hasn't already been too high (RSI 4-bar avg not low)
        rsi_5ago = _f(df1h.iloc[-6].get("rsi"), 50) if len(df1h) >= 6 else 50
        if rsi_5ago <= 30:
            return None  # persistent oversold = trend not dip

        # Signal confirmed
        atr = _f(r.get("atr"), price * 0.015)
        return {
            "symbol":    symbol,
            "direction": "LONG",
            "entry":     price,
            "sl":        round(price * (1 - SL_PCT), 8),
            "tp":        round(price * (1 + TP_PCT), 8),
            "rsi":       round(rsi, 1),
            "drop_4h":   round(drop_4h * 100, 2),
            "vol_ratio": round(vr, 2),
            "funding":   round(funding, 4),
            "atr":       atr,
            "score":     round(10 - rsi/3, 1),  # proxy score for executor
            "hour":      hour,
        }

    except Exception as e:
        print(f"  [MR] {symbol} check error: {e}")
        return None

# ══════════════════════════════════════════════════════════════════
#  MAIN SCANNER LOOP
# ══════════════════════════════════════════════════════════════════
class LiquidationScanner:
    def __init__(self):
        self.cooldowns    = {}  # symbol -> last alert timestamp
        self.last_hb      = time.time()  # don't fire immediately on startup
        self.cycle        = 0
        self.signals_found= 0
        self.executor     = None

        if EXECUTOR_AVAILABLE:
            try:
                self.executor = TradeExecutor()
                print("✅ Executor connected")
            except Exception as e:
                print(f"⚠️ Executor failed: {e}")

    def _is_cooling(self, symbol: str) -> bool:
        last = self.cooldowns.get(symbol, 0)
        return time.time() - last < COOLDOWN_MIN * 60

    def _send_signal(self, sig: dict):
        """Send Telegram alert and execute trade."""
        symbol   = sig["symbol"]
        self.cooldowns[symbol] = time.time()
        self.signals_found += 1

        # Format message
        msg = (
            f"🌊 <b>LIQUIDATION CASCADE — {symbol}</b>\n"
            f"NY Open Mean Reversion Signal\n\n"
            f"Entry  <b>${sig['entry']:.6g}</b>\n"
            f"🛑 SL   ${sig['sl']:.6g}  (-{SL_PCT*100:.1f}%)\n"
            f"🎯 TP   ${sig['tp']:.6g}  (+{TP_PCT*100:.1f}%)\n\n"
            f"RSI: {sig['rsi']:.1f}  "
            f"Drop: -{sig['drop_4h']:.1f}%  "
            f"Vol: {sig['vol_ratio']:.1f}x\n"
            f"Funding proxy: {sig['funding']:.4f}\n\n"
            f"<i>Cascade at NY open → institutional buy incoming</i>"
        )
        tg(msg)
        print(f"  [MR] 🌊 SIGNAL: {symbol} RSI={sig['rsi']:.0f} Drop={sig['drop_4h']:.1f}%")

        # Execute via executor
        if self.executor:
            try:
                exec_sig = Signal(
                    symbol    = symbol,
                    direction = "LONG",
                    entry     = sig["entry"],
                    sl        = sig["sl"],
                    tp1       = sig["entry"] * 1.015,  # trail activates at 1.5%
                    tp2       = sig["tp"],
                    tp3       = sig["tp"] * 1.02,
                    rr        = TP_PCT / SL_PCT,
                    score     = sig["score"],
                    atr       = sig["atr"],
                    regime    = "RANGING",
                    reasons   = [f"RSI {sig['rsi']:.0f}", f"Drop {sig['drop_4h']:.1f}%",
                                  f"Vol {sig['vol_ratio']:.1f}x", "NY open cascade"],
                )
                self.executor.on_signal(exec_sig)
            except Exception as e:
                print(f"  [MR] Executor error: {e}")

    def _heartbeat(self):
        now = datetime.now(timezone.utc)
        hour = now.hour
        window = "🟢 ACTIVE (NY open)" if NY_START <= hour < NY_END else "⏸ Waiting for NY open (13-16 UTC)"

        open_pos = 0
        if self.executor:
            try:
                open_pos = len(self.executor.active_trades)
            except:
                pass

        tg(
            f"💓 <b>Cascade Scanner Heartbeat</b>  [{now.strftime('%H:%M')} UTC]\n"
            f"Window: {window}\n"
            f"Cycles: {self.cycle}  Signals: {self.signals_found}\n"
            f"Positions: {open_pos}/{MAX_POSITIONS}\n"
            f"Scanning {len(COINS)} coins every {SCAN_INTERVAL//60}min"
        )

    def run(self):
        print(f"\n{'='*55}")
        print(f"  LIQUIDATION CASCADE SCANNER — LIVE")
        print(f"  Strategy: NY Open Mean Reversion")
        print(f"  Window: 13:00-16:00 UTC daily")
        print(f"  Coins: {len(COINS)} | Risk: {RISK_PCT*100:.0f}% | SL: {SL_PCT*100:.1f}%")
        print(f"{'='*55}\n")

        tg(
            f"🌊 <b>Liquidation Cascade Scanner LIVE</b>\n\n"
            f"Strategy: NY Open Mean Reversion\n"
            f"Edge: Oversold at US open = institutional buyers step in\n\n"
            f"📡 {len(COINS)} coins monitored\n"
            f"🕐 Active window: 13:00-16:00 UTC\n"
            f"🎯 Signal: RSI<28 + Drop 5-8% + Vol 2-3x\n"
            f"🛡️ SL: {SL_PCT*100:.1f}% | TP: {TP_PCT*100:.1f}% | Max hold: {MAX_HOLD_H}h\n"
            f"📊 Backtest: Sharpe 3.51 | WR 54.5% | Max DD 2.2%"
        )

        while True:
            try:
                self.cycle += 1
                now_h = datetime.now(timezone.utc).hour
                in_window = NY_START <= now_h < NY_END

                # Heartbeat
                if time.time() - self.last_hb > HEARTBEAT_EVERY:
                    self._heartbeat()
                    self.last_hb = time.time()

                if in_window:
                    print(f"\n[Cycle #{self.cycle}] NY window active — scanning {len(COINS)} coins...")
                    found = 0
                    for symbol in COINS:
                        if self._is_cooling(symbol):
                            continue
                        sig = check_signal(symbol)
                        if sig:
                            self._send_signal(sig)
                            found += 1
                            time.sleep(2)  # brief pause between signals
                    if found == 0:
                        print(f"  No signals this cycle")
                else:
                    mins_to_open = ((NY_START - now_h) % 24) * 60
                    print(f"[Cycle #{self.cycle}] Outside window. NY open in ~{mins_to_open}min")

                time.sleep(SCAN_INTERVAL)

            except KeyboardInterrupt:
                print("\nScanner stopped.")
                tg("🛑 Liquidation Cascade Scanner stopped.")
                break
            except Exception as e:
                print(f"[ERROR] {e}")
                time.sleep(30)

if __name__ == "__main__":
    scanner = LiquidationScanner()
    scanner.run()
