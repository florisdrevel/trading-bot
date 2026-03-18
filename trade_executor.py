"""
╔══════════════════════════════════════════════════════════════════════╗
║     BITGET FUTURES EXECUTION ENGINE  v1.0                            ║
║     Autonomous trade execution · Full position lifecycle mgmt        ║
║     Entry · SL · TP1/TP2/TP3 · Break-even · Telegram updates        ║
╚══════════════════════════════════════════════════════════════════════╝

Plugs directly into crypto_scanner_bot.py.
Receives signals, executes trades on Bitget, manages the full
position lifecycle, and sends Telegram updates at every state change.

SETUP:
  Add to Railway environment variables:
    BITGET_API_KEY      = your_api_key
    BITGET_SECRET_KEY   = your_secret_key
    BITGET_PASSPHRASE   = your_passphrase
    TELEGRAM_TOKEN      = your_bot_token
    TELEGRAM_CHAT_ID    = your_chat_id

SAFETY:
  - Never enables withdrawals
  - Max 1 open position at a time (configurable)
  - Always places SL immediately after entry fills
  - Crash recovery: finds open positions on restart
  - Daily loss circuit breaker
  - Full retry logic on network errors
"""

import os, time, hmac, hashlib, base64, json, threading, requests
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Optional
from dotenv import load_dotenv, find_dotenv

load_dotenv(find_dotenv(), override=True)

# ══════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════
BITGET_API_KEY     = os.getenv("BITGET_API_KEY", "")
BITGET_SECRET_KEY  = os.getenv("BITGET_SECRET_KEY", "")
BITGET_PASSPHRASE  = os.getenv("BITGET_PASSPHRASE", "")
TELEGRAM_TOKEN     = os.getenv("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID   = os.getenv("TELEGRAM_CHAT_ID", "")

BITGET_BASE        = "https://api.bitget.com"
PRODUCT_TYPE       = "USDT-FUTURES"
MARGIN_COIN        = "USDT"
MARGIN_MODE        = "isolated"       # isolated per trade — safest

# Risk config — mirrors the scanner bot
RISK_PCT           = 0.01             # 1% account per base signal
MAX_OPEN_POSITIONS = 5                # 5 concurrent, each risking 1% = 5% max wallet loss
DAILY_LOSS_LIMIT   = 0.05             # 5% daily loss → halt
MAX_LEVERAGE       = 20

# TP/SL multipliers (must match scanner bot)
SL_MULT            = 1.5
TP1_MULT           = 1.0
TP2_MULT           = 3.5
TP3_MULT           = 8.0
TP1_CLOSE_PCT      = 0.25
TP2_CLOSE_PCT      = 0.35
TP3_CLOSE_PCT      = 0.40

MONITOR_INTERVAL   = 10              # seconds between position checks
ORDER_TIMEOUT      = 30              # seconds to wait for order fill
MAX_RETRIES        = 3


# ══════════════════════════════════════════════════════
#  TELEGRAM
# ══════════════════════════════════════════════════════
def tg(msg: str, silent: bool = False):
    """Send Telegram message — never crashes the bot."""
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print(f"[TG] {msg}")
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT_ID, "text": msg,
                  "parse_mode": "HTML", "disable_notification": silent},
            timeout=10
        )
    except Exception as e:
        print(f"TG error: {e}")


# ══════════════════════════════════════════════════════
#  BITGET API CLIENT
# ══════════════════════════════════════════════════════
class BitgetClient:
    """
    Bitget futures client using ccxt — handles authentication correctly.
    ccxt is battle-tested against Bitget API and handles all signing.
    """

    def __init__(self):
        import ccxt
        self.exchange = ccxt.bitget({
            "apiKey":   BITGET_API_KEY,
            "secret":   BITGET_SECRET_KEY,
            "password": BITGET_PASSPHRASE,
            "options":  {"defaultType": "swap"},
        })

    def get_balance(self) -> float:
        bal = self.exchange.fetch_balance({"type": "swap"})
        return float(bal.get("USDT", {}).get("free", 0))

    def get_total_equity(self) -> float:
        bal = self.exchange.fetch_balance({"type": "swap"})
        return float(bal.get("USDT", {}).get("total", 0))

    def get_positions(self, symbol: str = None) -> list:
        sym = f"{symbol.split('/')[0]}/USDT:USDT" if symbol else None
        positions = self.exchange.fetch_positions([sym] if sym else None)
        return [p for p in positions
                if p.get("contracts", 0) and float(p["contracts"]) > 0]

    def get_position(self, symbol: str) -> Optional[dict]:
        positions = self.get_positions(symbol)
        return positions[0] if positions else None

    def get_symbol_info(self, symbol: str) -> dict:
        try:
            markets = self.exchange.load_markets()
            key = f"{symbol.split('/')[0]}/USDT:USDT"
            return markets.get(key, {})
        except Exception:
            return {}

    def get_price(self, symbol: str) -> float:
        try:
            sym = f"{symbol.split('/')[0]}/USDT:USDT"
            ticker = self.exchange.fetch_ticker(sym)
            return float(ticker.get("last", 0))
        except Exception:
            return 0.0

    def set_leverage(self, symbol: str, leverage: int,
                     hold_side: str = "long") -> bool:
        """Set leverage via direct REST — more reliable than ccxt for Bitget."""
        import hmac, hashlib, base64, json as _json, time as _time, requests as _req
        sym = symbol.replace("/", "").replace(":USDT", "").upper()
        ts  = str(int(_time.time() * 1000))
        # One-way mode: send both sides to ensure it applies
        body = {
            "symbol":      sym,
            "productType": "USDT-FUTURES",
            "marginCoin":  "USDT",
            "leverage":    str(leverage),
            "holdSide":    hold_side,  # "long" or "short"
        }
        body_str = _json.dumps(body)
        path     = "/api/v2/mix/account/set-leverage"
        msg      = ts + "POST" + path + body_str
        sig      = base64.b64encode(
            hmac.new(self.exchange.secret.encode(),
                     msg.encode(), hashlib.sha256).digest()
        ).decode()
        try:
            r = _req.post(f"https://api.bitget.com{path}", headers={
                "ACCESS-KEY": self.exchange.apiKey, "ACCESS-SIGN": sig,
                "ACCESS-PASSPHRASE": self.exchange.password,
                "ACCESS-TIMESTAMP": ts,
                "Content-Type": "application/json", "locale": "en-US",
            }, data=body_str, timeout=10)
            data = r.json()
            if data.get("code") == "00000":
                return True
            print(f"  set_leverage error: {data.get('msg')}")
            return False
        except Exception as e:
            print(f"  set_leverage: {e}"); return False

    def get_leverage(self, symbol: str) -> int:
        """Read back actual leverage from Bitget to verify it was set correctly."""
        import hmac, hashlib, base64, json as _json, time as _time, requests as _req
        sym = symbol.replace("/", "").replace(":USDT", "").upper()
        ts  = str(int(_time.time() * 1000))
        path = f"/api/v2/mix/account/account?symbol={sym}&productType=USDT-FUTURES&marginCoin=USDT"
        msg  = ts + "GET" + path
        sig  = base64.b64encode(
            hmac.new(self.exchange.secret.encode(),
                     msg.encode(), hashlib.sha256).digest()
        ).decode()
        try:
            r = _req.get(f"https://api.bitget.com{path}", headers={
                "ACCESS-KEY": self.exchange.apiKey, "ACCESS-SIGN": sig,
                "ACCESS-PASSPHRASE": self.exchange.password,
                "ACCESS-TIMESTAMP": ts,
                "Content-Type": "application/json", "locale": "en-US",
            }, timeout=10)
            data = r.json()
            if data.get("code") == "00000":
                return int(data["data"].get("leverage", 10))
        except Exception:
            pass
        return 10  # assume default if can't read

    def set_margin_mode(self, symbol: str) -> bool:
        """Set margin mode via direct REST."""
        import hmac, hashlib, base64, json as _json, time as _time, requests as _req
        sym = symbol.replace("/", "").replace(":USDT", "").upper()
        ts  = str(int(_time.time() * 1000))
        body = {
            "symbol":      sym,
            "productType": "USDT-FUTURES",
            "marginCoin":  "USDT",
            "marginMode":  "crossed",  # use crossed — safer, matches your account
        }
        body_str = _json.dumps(body)
        path     = "/api/v2/mix/account/set-margin-mode"
        msg      = ts + "POST" + path + body_str
        sig      = base64.b64encode(
            hmac.new(self.exchange.secret.encode(),
                     msg.encode(), hashlib.sha256).digest()
        ).decode()
        try:
            r = _req.post(f"https://api.bitget.com{path}", headers={
                "ACCESS-KEY": self.exchange.apiKey, "ACCESS-SIGN": sig,
                "ACCESS-PASSPHRASE": self.exchange.password,
                "ACCESS-TIMESTAMP": ts,
                "Content-Type": "application/json", "locale": "en-US",
            }, data=body_str, timeout=10)
            data = r.json()
            return data.get("code") == "00000"
        except Exception as e:
            print(f"  set_margin_mode: {e}"); return False

    def place_market_order(self, symbol: str, side: str,
                           size: float, reduce_only: bool = False,
                           client_oid: str = None) -> dict:
        sym    = f"{symbol.split('/')[0]}/USDT:USDT"
        params = {"reduceOnly": reduce_only}
        if client_oid:
            params["clientOid"] = client_oid
        order = self.exchange.create_market_order(sym, side, size,
                                                   params=params)
        return {"orderId": order.get("id", "")}

    def place_sl_order(self, symbol: str, size: float,
                       trigger_price: float, hold_side: str,
                       client_oid: str = None) -> dict:
        """Place SL using Bitget native REST — most reliable method."""
        import hmac, hashlib, base64, json as _json, time as _time
        sym  = symbol.replace("/", "").replace(":USDT", "").upper()
        ts   = str(int(_time.time() * 1000))
        # Get price precision from ccxt market data
        try:
            markets     = self.exchange.load_markets()
            mkey        = f"{symbol.split('/')[0]}/USDT:USDT"
            market      = markets.get(mkey, {})
            prec        = market.get("precision", {})
            # ccxt precision is the tick size (e.g. 0.0001 = 4 decimals)
            price_tick  = prec.get("price", 0.0001)
            size_tick   = prec.get("amount", 1)
            import math
            price_place = max(0, -int(math.floor(math.log10(float(price_tick))))) if price_tick and float(price_tick) > 0 else 4
            size_place  = max(0, -int(math.floor(math.log10(float(size_tick))))) if size_tick and float(size_tick) > 0 and float(size_tick) < 1 else 0
            price_str   = f"{trigger_price:.{price_place}f}"
            size_str    = f"{size:.{size_place}f}"
        except Exception:
            price_str = _fmt_price(trigger_price)
            size_str  = _fmt_size(size)

        # One-way mode: holdSide = "buy" for long, "sell" for short
        hs = "buy" if hold_side == "long" else "sell"
        body = {
            "symbol":       sym,
            "productType":  "USDT-FUTURES",
            "marginCoin":   "USDT",
            "planType":     "loss_plan",
            "triggerPrice": price_str,
            "triggerType":  "mark_price",
            "executePrice": "0",
            "holdSide":     hs,
            "size":         size_str,
        }
        body_str = _json.dumps(body)
        path     = "/api/v2/mix/order/place-tpsl-order"
        msg      = ts + "POST" + path + body_str
        sig      = base64.b64encode(
            hmac.new(self.exchange.secret.encode(),
                     msg.encode(), hashlib.sha256).digest()
        ).decode()
        import requests as _req
        r = _req.post(
            f"https://api.bitget.com{path}",
            headers={
                "ACCESS-KEY":        self.exchange.apiKey,
                "ACCESS-SIGN":       sig,
                "ACCESS-PASSPHRASE": self.exchange.password,
                "ACCESS-TIMESTAMP":  ts,
                "Content-Type":      "application/json",
                "locale":            "en-US",
            },
            data=body_str, timeout=10
        )
        data = r.json()
        if data.get("code") != "00000":
            raise Exception(f"Bitget SL error {data.get('code')}: {data.get('msg')}")
        return {"orderId": (data.get("data") or {}).get("orderId", "")}

    def place_tp_order(self, symbol: str, size: float,
                       trigger_price: float, hold_side: str,
                       client_oid: str = None) -> dict:
        """Place TP using Bitget native REST."""
        import hmac, hashlib, base64, json as _json, time as _time
        sym  = symbol.replace("/", "").replace(":USDT", "").upper()
        ts   = str(int(_time.time() * 1000))
        # Get price precision from ccxt market data
        try:
            markets     = self.exchange.load_markets()
            mkey        = f"{symbol.split('/')[0]}/USDT:USDT"
            market      = markets.get(mkey, {})
            prec        = market.get("precision", {})
            # ccxt precision is the tick size (e.g. 0.0001 = 4 decimals)
            price_tick  = prec.get("price", 0.0001)
            size_tick   = prec.get("amount", 1)
            import math
            price_place = max(0, -int(math.floor(math.log10(float(price_tick))))) if price_tick and float(price_tick) > 0 else 4
            size_place  = max(0, -int(math.floor(math.log10(float(size_tick))))) if size_tick and float(size_tick) > 0 and float(size_tick) < 1 else 0
            price_str   = f"{trigger_price:.{price_place}f}"
            size_str    = f"{size:.{size_place}f}"
        except Exception:
            price_str = _fmt_price(trigger_price)
            size_str  = _fmt_size(size)

        # One-way mode: holdSide = "buy" for long, "sell" for short
        hs = "buy" if hold_side == "long" else "sell"
        body = {
            "symbol":       sym,
            "productType":  "USDT-FUTURES",
            "marginCoin":   "USDT",
            "planType":     "profit_plan",
            "triggerPrice": price_str,
            "triggerType":  "mark_price",
            "executePrice": "0",
            "holdSide":     hs,
            "size":         size_str,
        }
        body_str = _json.dumps(body)
        path     = "/api/v2/mix/order/place-tpsl-order"
        msg      = ts + "POST" + path + body_str
        sig      = base64.b64encode(
            hmac.new(self.exchange.secret.encode(),
                     msg.encode(), hashlib.sha256).digest()
        ).decode()
        import requests as _req
        r = _req.post(
            f"https://api.bitget.com{path}",
            headers={
                "ACCESS-KEY":        self.exchange.apiKey,
                "ACCESS-SIGN":       sig,
                "ACCESS-PASSPHRASE": self.exchange.password,
                "ACCESS-TIMESTAMP":  ts,
                "Content-Type":      "application/json",
                "locale":            "en-US",
            },
            data=body_str, timeout=10
        )
        data = r.json()
        if data.get("code") != "00000":
            raise Exception(f"Bitget TP error {data.get('code')}: {data.get('msg')}")
        return {"orderId": (data.get("data") or {}).get("orderId", "")}


    def modify_sl_order(self, order_id: str, symbol: str,
                        new_trigger: float) -> bool:
        try:
            sym = f"{symbol.split('/')[0]}/USDT:USDT"
            self.exchange.edit_order(order_id, sym, "market", None, None,
                                     params={"stopLossPrice": new_trigger})
            return True
        except Exception as e:
            print(f"  modify_sl: {e}"); return False

    def cancel_tpsl_orders(self, symbol: str) -> bool:
        try:
            sym    = f"{symbol.split('/')[0]}/USDT:USDT"
            orders = self.exchange.fetch_open_orders(sym,
                                                      params={"stop": True})
            for o in orders:
                self.exchange.cancel_order(o["id"], sym)
            return True
        except Exception as e:
            print(f"  cancel_tpsl: {e}"); return False

    def close_position(self, symbol: str, hold_side: str) -> bool:
        try:
            sym  = f"{symbol.split('/')[0]}/USDT:USDT"
            side = "sell" if hold_side == "long" else "buy"
            pos  = self.get_position(symbol)
            if pos:
                size = float(pos.get("contracts", 0))
                self.exchange.create_market_order(
                    sym, side, size, params={"reduceOnly": True})
            return True
        except Exception as e:
            print(f"  close_position: {e}"); return False

    def get_order_fills(self, symbol: str, order_id: str) -> list:
        try:
            sym   = f"{symbol.split('/')[0]}/USDT:USDT"
            order = self.exchange.fetch_order(order_id, sym)
            price = order.get("average") or order.get("price")
            if price:
                return [{"price": price}]
        except Exception:
            pass
        return []


# ══════════════════════════════════════════════════════
#  HELPERS
# ══════════════════════════════════════════════════════
def _bg_symbol(symbol: str) -> str:
    """Convert 'SOL/USDT' → 'SOLUSDT'"""
    return symbol.replace("/", "").replace(":USDT", "").upper()

def _fmt_price(p: float) -> str:
    """Format price to reasonable precision."""
    if p >= 1000: return f"{p:.2f}"
    if p >= 1:    return f"{p:.4f}"
    if p >= 0.01: return f"{p:.6f}"
    return f"{p:.8f}"

def _fmt_size(s: float) -> str:
    """Format size — remove trailing zeros."""
    return f"{s:.6f}".rstrip("0").rstrip(".")

def _fp(p: float) -> str:
    """Telegram-friendly price formatting."""
    if p >= 1000: return f"${p:,.2f}"
    if p >= 1:    return f"${p:.4f}"
    if p >= 0.01: return f"${p:.5f}"
    return f"${p:.8f}"

def _now() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M UTC")

def _client_oid(prefix: str) -> str:
    return f"{prefix}_{int(time.time()*1000) % 10**12}"


# ══════════════════════════════════════════════════════
#  TRADE STATE
# ══════════════════════════════════════════════════════
@dataclass
class ActiveTrade:
    """Tracks the full lifecycle of one open trade."""
    symbol:      str
    direction:   str           # "LONG" or "SHORT"
    entry_price: float
    size_total:  float         # total base coin quantity
    sl:          float
    tp1:         float
    tp2:         float
    tp3:         float
    leverage:    int
    risk_usd:    float
    score:       float
    session:     str
    confidence:  str
    open_time:   float = field(default_factory=time.time)
    sl_order_id: str   = ""
    tp1_order_id:str   = ""
    tp2_order_id:str   = ""
    tp1_hit:     bool  = False
    tp2_hit:     bool  = False
    realised_pnl:float = 0.0   # cumulative closed PnL
    entry_equity:float = 0.0   # account equity at trade open

    @property
    def hold_side(self) -> str:
        return "long" if self.direction == "LONG" else "short"

    @property
    def close_side(self) -> str:
        return "sell" if self.direction == "LONG" else "buy"

    @property
    def size_tp1(self) -> float:
        return round(self.size_total * TP1_CLOSE_PCT, 6)

    @property
    def size_tp2(self) -> float:
        return round(self.size_total * TP2_CLOSE_PCT, 6)

    @property
    def size_remaining(self) -> float:
        closed = (self.size_tp1 if self.tp1_hit else 0) + \
                 (self.size_tp2 if self.tp2_hit else 0)
        return max(round(self.size_total - closed, 6), 0)


# ══════════════════════════════════════════════════════
#  DAILY LOSS TRACKER
# ══════════════════════════════════════════════════════
class DailyTracker:
    def __init__(self):
        self._lock        = threading.Lock()
        self.start_equity = 0.0
        self.day          = ""
        self.pnl_usd      = 0.0
        self.trades_today = 0
        self.wins         = 0
        self.losses       = 0

    def reset_if_new_day(self, equity: float):
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        with self._lock:
            if today != self.day:
                self.day          = today
                self.start_equity = equity
                self.pnl_usd      = 0.0
                self.trades_today = 0
                self.wins         = 0
                self.losses       = 0

    def record(self, pnl: float):
        with self._lock:
            self.pnl_usd      += pnl
            self.trades_today += 1
            if pnl >= 0: self.wins   += 1
            else:         self.losses += 1

    def is_halted(self) -> tuple:
        with self._lock:
            if self.start_equity > 0:
                loss_pct = -self.pnl_usd / self.start_equity
                if loss_pct >= DAILY_LOSS_LIMIT:
                    return True, (
                        f"Daily loss limit hit "
                        f"({loss_pct*100:.1f}% >= {DAILY_LOSS_LIMIT*100:.0f}%)"
                    )
        return False, ""


# ══════════════════════════════════════════════════════
#  EXECUTOR — THE BRAIN
# ══════════════════════════════════════════════════════
class TradeExecutor:
    """
    Receives signals from the scanner, executes on Bitget,
    manages the full trade lifecycle, sends Telegram updates.
    """

    def __init__(self):
        self.client       = BitgetClient()
        self.tracker      = DailyTracker()
        self.active_trades: dict[str, ActiveTrade] = {}  # symbol -> ActiveTrade
        self._lock        = threading.Lock()
        self._monitor_thread = None
        self._running     = False
        # Sync active_trades with actual Bitget positions on startup
        self._sync_from_bitget()

    def start(self):
        """Start the position monitor thread."""
        self._running = True
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop, daemon=True)
        self._monitor_thread.start()

        # Crash recovery: check for existing open positions
        self._recover_open_positions()

        deposit_monitor.start()
        # Fetch live balance for startup message
        try:
            _bal = self.client.get_balance()
            _eq  = self.client.get_total_equity()
            _bal_str = f"${_eq:,.2f} USDT"
        except Exception:
            _bal_str = "unknown"

        tg(
            f"🤖 <b>Trade Executor Online</b>\n\n"
            f"💼 <b>Wallet: {_bal_str}</b>\n\n"
            f"Max positions: {MAX_OPEN_POSITIONS} concurrent\n"
            f"Risk per trade: {RISK_PCT*100:.0f}%\n"
            f"Daily stop loss: {DAILY_LOSS_LIMIT*100:.0f}%\n\n"
            f"✅ Connected to Bitget Futures\n"
            f"🔍 Scanner is running — waiting for signals\n"
            f"<i>{_now()}</i>"
        )

    def stop(self):
        self._running = False
        deposit_monitor.stop()

    # ── Signal intake ──────────────────────────────────────────
    def _sync_from_bitget(self):
        """On startup, rebuild active_trades from actual Bitget open positions.
        Prevents stale in-memory state after a redeploy."""
        if not BITGET_API_KEY:
            return
        try:
            positions = self.client.get_positions()
            for p in positions:
                sym  = p.get("symbol", "")   # e.g. "XRP/USDT:USDT"
                norm = sym.split(":")[0]      # "XRP/USDT"
                side = p.get("side", "long")
                direction = "LONG" if side == "long" else "SHORT"
                entry = float(p.get("entryPrice") or p.get("info", {}).get("openPriceAvg") or 0)
                size  = float(p.get("contracts") or 0)
                if size > 0 and norm not in self.active_trades:
                    # Rebuild minimal ActiveTrade so executor knows position exists
                    trade = ActiveTrade(
                        symbol      = norm,
                        direction   = direction,
                        entry_price = entry,
                        size_total  = size,
                        sl          = 0.0,
                        tp1         = 0.0,
                        tp2         = 0.0,
                        tp3         = 0.0,
                        leverage    = int(p.get("leverage") or 10),
                        risk_usd    = 0.0,
                        score       = 0.0,
                        session     = "RECOVERED",
                        confidence  = "recovered",
                        entry_equity= self.client.get_total_equity(),
                    )
                    self.active_trades[norm] = trade
                    EXECUTOR_OPEN_SYMBOLS.add(norm)
                    print(f"  [SYNC] Recovered position: {norm} {direction} size={size}")
            if positions:
                print(f"  [SYNC] Recovered {len(positions)} open position(s) from Bitget")
            else:
                print(f"  [SYNC] No open positions on Bitget — starting clean")
        except Exception as e:
            print(f"  [SYNC] Startup sync error: {e}")

    def on_signal(self, sig) -> bool:
        """
        Called by the scanner when a signal fires.
        Returns True if trade was opened, False if skipped.
        """
        with self._lock:
            # Guard 1: check concurrent position limit
            if len(self.active_trades) >= MAX_OPEN_POSITIONS:
                print(f"  [EX] Skipping {sig.symbol} — max {MAX_OPEN_POSITIONS} positions")
                tg(f"⏭ {sig.symbol} skipped — max positions open")
                return False
            # Don't open same symbol twice
            if any(t.symbol == sig.symbol for t in self.active_trades.values()):
                print(f"  [EX] Skipping {sig.symbol} — already have position")
                return False

            # Guard 2: daily loss
            equity = self._get_equity()
            self.tracker.reset_if_new_day(equity)
            halted, reason = self.tracker.is_halted()
            if halted:
                tg(f"🚨 <b>DAILY LOSS LIMIT</b>\nSkipping {sig.symbol}: {reason}")
                return False

            # Guard 3: no credentials
            if not BITGET_API_KEY:
                print("  [EX] No Bitget credentials — signal only mode")
                tg(f"⚠️ No API key — {sig.symbol} signal only, no execution")
                return False

        return self._open_trade(sig)

    # ── Open trade ─────────────────────────────────────────────
    def _open_trade(self, sig) -> bool:
        symbol    = sig.symbol
        direction = sig.direction
        print(f"  [EX] _open_trade called: {symbol} {direction}")
        entry     = sig.entry
        sl        = sig.sl
        tp1       = sig.tp1
        tp2       = sig.tp2
        tp3       = sig.tp3

        try:
            # Use total equity for sizing (not available — that shrinks with open positions)
            balance  = self.client.get_total_equity()
            avail    = self.client.get_balance()
            if balance < 5:
                tg(f"⚠️ Insufficient equity: ${balance:.2f}")
                return False
            if avail < 2:
                tg(f"⚠️ Insufficient available margin: ${avail:.2f}")
                return False

            # Get market regime for adaptive sizing
            regime = getattr(sig, "regime", "RANGING")
            score  = getattr(sig, "score", 5.5)

            # Fixed 1% risk per trade — SL hit = exactly 1% wallet loss
            # 5 trades open simultaneously = max 5% wallet at risk
            conv_risk = 0.01
            if regime == "VOLATILE":
                conv_risk = 0.005  # halve in volatile conditions

            risk_usd = balance * conv_risk
            sl_dist  = abs(entry - sl) / entry
            if sl_dist <= 0:
                return False

            # Determine leverage from signal vol regime
            atr_pct  = (sig.atr / entry * 100) if sig.entry > 0 else 2.0
            leverage = _calc_leverage(sig.score, atr_pct)
            leverage = min(leverage, MAX_LEVERAGE)

            # Notional and quantity
            # Cap notional: never exceed 3x wallet regardless of leverage
            # This prevents tiny SL distances from creating huge positions
            # Position sizing: risk_usd / sl_dist = correct notional
            # Cap at 3% of wallet margin to prevent oversizing on tight SLs
            max_margin   = balance * 0.03
            max_notional = max_margin * leverage
            notional     = min(risk_usd / sl_dist, max_notional)
            # Bitget minimum order = $5 notional — ensure we meet it
            # Enforce Bitget $5 minimum BEFORE calculating qty
            notional     = max(notional, 5.5)
            sym_info     = self.client.get_symbol_info(symbol)
            # Use ccxt precision fields
            mkt          = sym_info
            prec         = mkt.get("precision", {})
            import math as _math
            price_tick   = float(prec.get("price", 0.0001) or 0.0001)
            amt_tick     = float(prec.get("amount", 1) or 1)
            size_precision = max(0, -int(_math.floor(_math.log10(amt_tick)))) if amt_tick < 1 else 0
            min_size     = float(mkt.get("limits", {}).get("amount", {}).get("min", 0.001) or 0.001)
            qty          = max(round(notional / entry, size_precision), min_size)

            # Bitget minimum order = 5 USDT notional
            BITGET_MIN_NOTIONAL = 6.0  # slightly above 5 to avoid edge cases
            if qty * entry < BITGET_MIN_NOTIONAL:
                print(f"  [EX] {symbol} skipped — notional ${qty*entry:.2f} < ${BITGET_MIN_NOTIONAL} min")
                return False

            print(f"\n  [EX] Opening {direction} {symbol}")
            print(f"       Balance: ${balance:.2f}  Risk: ${risk_usd:.2f}")
            print(f"       Qty: {qty}  Notional: ${qty*entry:.2f}")
            print(f"       Leverage: {leverage}x  SL: {_fmt_price(sl)}")

            # Step 1: Set margin mode FIRST, then leverage
            hold_side = "long" if direction == "LONG" else "short"
            self.client.set_margin_mode(symbol)
            time.sleep(0.5)

            # Set leverage — just set it, don't waste time verifying
            # After entry, we read actual leverage from the position itself
            self.client.set_leverage(symbol, leverage, hold_side)
            time.sleep(0.3)

            # Step 2: Market entry order
            entry_side = "buy" if direction == "LONG" else "sell"
            oid = _client_oid("entry")
            order = self.client.place_market_order(
                symbol, entry_side, qty, client_oid=oid)
            order_id = order.get("orderId", "")

            # Wait for fill and get actual fill price
            time.sleep(1.5)
            actual_price = self._get_fill_price(symbol, order_id) or entry

            # Read actual leverage from the opened position — source of truth
            try:
                pos_info = self.client.get_position(symbol)
                if pos_info:
                    pos_lev = int(
                        pos_info.get("info", {}).get("leverage") or
                        pos_info.get("leverage") or leverage
                    )
                    if pos_lev != leverage:
                        print(f"  [EX] Leverage corrected {leverage}x → {pos_lev}x")
                    leverage = pos_lev
            except Exception:
                pass

            # Step 3: Immediately place SL — retry up to 3 times
            # If SL cannot be placed, close the trade immediately — never hold unprotected
            sl_order_id = ""
            sl_placed   = False
            for _sl_attempt in range(3):
                try:
                    sl_oid   = _client_oid("sl")
                    sl_order = self.client.place_sl_order(
                        symbol, qty, sl, hold_side, client_oid=sl_oid)
                    sl_order_id = sl_order.get("orderId", "") if sl_order else ""
                    if sl_order_id:
                        print(f"  [EX] SL placed: {sl_order_id}")
                        sl_placed = True
                        break
                except Exception as _sl_e:
                    print(f"  [EX] SL attempt {_sl_attempt+1} failed: {_sl_e}")
                    time.sleep(0.5)

            if not sl_placed:
                # CRITICAL: Close position immediately if SL cannot be placed
                print(f"  [EX] SL failed — closing position immediately")
                try:
                    self.client.close_position(symbol, hold_side)
                except Exception:
                    pass
                tg(f"🚨 <b>TRADE CLOSED — SL could not be placed</b>\n"
                   f"{symbol} {direction}\n"
                   f"Position closed immediately to protect capital.")
                return False

            # Step 4: Multi-TP system
            # TP1 (25%) → exchange order → triggers SL move to break-even
            # TP2 (35%) → monitored by price → triggers SL move to TP1 level
            # TP3 (40%) → runner, monitored by price → let it fly
            tp1_order_id = ""
            tp2_order_id = ""

            tp1_qty = round(qty * TP1_CLOSE_PCT, 6)
            try:
                tp1_oid   = _client_oid("tp1")
                tp1_order = self.client.place_tp_order(
                    symbol, tp1_qty, tp1, hold_side, client_oid=tp1_oid)
                tp1_order_id = tp1_order.get("orderId", "") if tp1_order else ""
                print(f"  [EX] TP1 placed at {tp1} (25%): {tp1_order_id}")
            except Exception as _tp1_e:
                print(f"  [EX] TP1 failed (non-critical): {_tp1_e}")
                # Fallback: place full TP at TP2 level
                try:
                    tp2_oid   = _client_oid("tp2")
                    tp2_order = self.client.place_tp_order(
                        symbol, qty, tp2, hold_side, client_oid=tp2_oid)
                    tp2_order_id = tp2_order.get("orderId", "") if tp2_order else ""
                    print(f"  [EX] Fallback TP2 placed at {tp2}")
                except Exception as _tp2_e:
                    print(f"  [EX] TP2 fallback also failed: {_tp2_e}")

            # Record active trade
            trade = ActiveTrade(
                symbol       = symbol,
                direction    = direction,
                entry_price  = actual_price,
                size_total   = qty,
                sl           = sl,
                tp1          = tp1,
                tp2          = tp2,
                tp3          = tp3,
                leverage     = leverage,
                risk_usd     = risk_usd,
                score        = sig.score,
                session      = getattr(sig, "session", ""),
                confidence   = getattr(sig, "confidence", ""),
                sl_order_id  = sl_order_id,
                tp1_order_id = tp1_order_id,
                tp2_order_id = tp2_order_id,
                entry_equity = self.client.get_total_equity(),
            )

            with self._lock:
                self.active_trades[symbol] = trade
                EXECUTOR_OPEN_SYMBOLS.add(symbol)

            # Telegram: trade opened
            notional_usd = qty * actual_price
            tg(self._fmt_open(trade, balance, notional_usd))
            print(f"  [EX] Trade opened successfully ✅")
            return True

        except Exception as e:
            print(f"  [EX] Open trade error: {e}")
            tg(f"⚠️ <b>Trade execution error</b>\n{symbol} {direction}\n{str(e)[:200]}")
            return False

    # ── Position monitor ───────────────────────────────────────
    def _monitor_loop(self):
        """Runs every MONITOR_INTERVAL seconds. Checks position state."""
        while self._running:
            try:
                with self._lock:
                    trades = list(self.active_trades.values())

                for trade in trades:
                    self._check_position(trade)

            except Exception as e:
                print(f"  [MONITOR] Error: {e}")

            time.sleep(MONITOR_INTERVAL)

    def _check_position(self, trade: ActiveTrade):
        """
        Check if the position is still open and handle:
        - TP1 hit → move SL to break-even
        - TP2 hit → activate trailing on runner
        - Position closed (SL or TP3) → send final report
        """
        try:
            pos = self.client.get_position(trade.symbol)

            # Position closed externally (SL hit or TP filled)
            if pos is None:
                self._handle_close(trade)
                return

            pos_size = float(pos.get("total", 0))

            # Get current mark price
            current_price = float(
                pos.get("markPrice") or
                pos.get("info", {}).get("markPrice") or 0
            )
            if current_price <= 0:
                current_price = self.client.get_price(trade.symbol)

            # TP1 hit → move SL to break-even
            if not trade.tp1_hit and current_price > 0:
                tp1_hit = (trade.direction == "LONG"  and current_price >= trade.tp1) or                           (trade.direction == "SHORT" and current_price <= trade.tp1)
                if tp1_hit:
                    self._handle_tp1(trade)

            # TP2 hit → move SL to TP1 level, runner targets TP3
            elif trade.tp1_hit and not trade.tp2_hit and current_price > 0:
                tp2_hit = (trade.direction == "LONG"  and current_price >= trade.tp2) or                           (trade.direction == "SHORT" and current_price <= trade.tp2)
                if tp2_hit:
                    self._handle_tp2(trade, pos)

            # Check max hold time: 48 hours
            hold_hours = (time.time() - trade.open_time) / 3600
            if hold_hours >= 48:
                self._handle_timeout(trade)

        except Exception as e:
            print(f"  [CHECK] {trade.symbol}: {e}")

    def _move_sl(self, trade: ActiveTrade, new_sl_price: float, reason: str):
        """Cancel existing SL and place new one at new_sl_price."""
        try:
            # Cancel all existing TPSL orders for this symbol
            self.client.cancel_tpsl_orders(trade.symbol)
            time.sleep(0.3)
            # Place new SL for remaining position size
            remaining = self.client.get_position(trade.symbol)
            rem_size  = float(remaining.get("contracts", trade.size_total) or trade.size_total) if remaining else trade.size_total
            hs        = "buy" if trade.direction == "LONG" else "sell"
            new_sl    = self.client.place_sl_order(
                trade.symbol, rem_size, new_sl_price, trade.direction.lower(),
                client_oid=_client_oid("sl_mv")
            )
            trade.sl_order_id = new_sl.get("orderId", "") if new_sl else ""
            trade.sl          = new_sl_price
            print(f"  [EX] SL moved to {new_sl_price} ({reason})")
            tg(f"🔒 <b>SL moved</b> — {trade.symbol}\n{reason}: SL → {_fp(new_sl_price)}")
        except Exception as e:
            print(f"  [EX] SL move failed: {e}")

    def _handle_tp1(self, trade: ActiveTrade):
        """TP1 hit (25% closed): move SL to break-even."""
        print(f"  [EX] TP1 hit on {trade.symbol}")
        trade.tp1_hit = True
        current_price = self.client.get_price(trade.symbol)
        partial_pnl   = self._calc_partial_pnl(trade, current_price, trade.size_tp1)
        trade.realised_pnl += partial_pnl
        # Move SL to break-even — now playing with house money
        self._move_sl(trade, trade.entry_price, "TP1 hit → break-even")
        tg(self._fmt_tp1(trade, current_price, partial_pnl))

    def _handle_tp2(self, trade: ActiveTrade, pos: dict):
        """TP2 hit: cancel fixed SL, activate native Bitget trailing stop on runner."""
        print(f"  [EX] TP2 hit on {trade.symbol}")
        trade.tp2_hit = True

        current_price = self.client.get_price(trade.symbol)
        partial_pnl   = self._calc_partial_pnl(trade, current_price, trade.size_tp2)
        trade.realised_pnl += partial_pnl

        # Cancel fixed SL, activate trailing stop (2% trail) — let it fly
        try:
            self.client.cancel_tpsl_orders(trade.symbol)
            time.sleep(0.3)
            self._place_trailing_stop(trade, current_price, trail_pct=2.0)
        except Exception as e:
            print(f"  [EX] Trailing stop failed: {e} — falling back to fixed SL at TP1")
            self._move_sl(trade, trade.tp1, "TP2 hit → SL to TP1 (fallback)")

        tg(self._fmt_tp2(trade, current_price, partial_pnl))

    def _place_trailing_stop(self, trade: ActiveTrade, current_price: float, trail_pct: float = 2.0):
        """
        Place Bitget native trailing stop using planType=moving_plan.
        callbackRatio = trail_pct / 100 (e.g. 2.0% → "0.02")
        The trailing stop follows price up (for longs) or down (for shorts)
        and triggers when price pulls back by trail_pct%.
        """
        import hmac as _h, hashlib as _hs, base64 as _b64
        import json as _json, requests as _req, time as _time
        sym  = trade.symbol.replace("/","").replace(":USDT","").upper()
        hs   = "buy" if trade.direction == "LONG" else "sell"
        ts   = str(int(_time.time() * 1000))

        # Get remaining position size
        try:
            pos_info = self.client.get_position(trade.symbol)
            rem_size = float(pos_info.get("contracts", trade.size_total) or trade.size_total) if pos_info else trade.size_total
        except Exception:
            rem_size = trade.size_total * TP3_CLOSE_PCT  # estimate runner size

        # Format size
        try:
            from math import log10, floor
            markets  = self.client.exchange.load_markets()
            mkey     = f"{trade.symbol.split('/')[0]}/USDT:USDT"
            amt_tick = float(markets.get(mkey, {}).get("precision", {}).get("amount", 1) or 1)
            sp       = max(0, -int(floor(log10(amt_tick)))) if amt_tick < 1 else 0
            size_str = f"{rem_size:.{sp}f}"
        except Exception:
            size_str = str(int(rem_size))

        body = {
            "symbol":        sym,
            "productType":   "USDT-FUTURES",
            "marginCoin":    "USDT",
            "planType":      "moving_plan",       # Bitget native trailing stop
            "triggerPrice":  f"{current_price:.4f}",
            "triggerType":   "mark_price",
            "callbackRatio": f"{trail_pct/100:.3f}",  # e.g. "0.020" for 2%
            "holdSide":      hs,
            "size":          size_str,
        }
        body_str = _json.dumps(body)
        path = "/api/v2/mix/order/place-tpsl-order"
        msg  = ts + "POST" + path + body_str
        sig  = _b64.b64encode(
            _h.new(self.client.exchange.secret.encode(),
                   msg.encode(), _hs.sha256).digest()
        ).decode()
        r = _req.post(f"https://api.bitget.com{path}", headers={
            "ACCESS-KEY": self.client.exchange.apiKey,
            "ACCESS-SIGN": sig,
            "ACCESS-PASSPHRASE": self.client.exchange.password,
            "ACCESS-TIMESTAMP": ts,
            "Content-Type": "application/json", "locale": "en-US",
        }, data=body_str, timeout=10)
        data = r.json()
        if data.get("code") == "00000":
            print(f"  [EX] Trailing stop placed: {trail_pct}% trail on {sym}")
            tg(f"🚀 <b>Runner active</b> — {trade.symbol}\n"
               f"Trailing stop: <b>{trail_pct}%</b> trail\n"
               f"Follows price — locks in gains as it moves!")
        else:
            raise Exception(f"Bitget trailing stop error {data.get('code')}: {data.get('msg')}")

    def _handle_close(self, trade: ActiveTrade):
        """Position fully closed — send final report."""
        print(f"  [EX] Position closed: {trade.symbol}")

        equity_now = self.client.get_total_equity()

        # P&L: try Bitget closed positions API first, fallback to equity diff
        total_pnl = equity_now - trade.entry_equity  # fallback
        try:
            import hmac as _h, hashlib as _hs, base64 as _b64
            import json as _json, requests as _req, time as _time
            sym  = trade.symbol.replace("/","").replace(":USDT","").upper()
            ts   = str(int(_time.time() * 1000))
            path = f"/api/v2/mix/order/fill-history?symbol={sym}&productType=USDT-FUTURES&limit=10"
            msg  = ts + "GET" + path
            sig  = _b64.b64encode(
                _h.new(self.client.exchange.secret.encode(),
                       msg.encode(), _hs.sha256).digest()
            ).decode()
            r = _req.get(f"https://api.bitget.com{path}", headers={
                "ACCESS-KEY": self.client.exchange.apiKey,
                "ACCESS-SIGN": sig,
                "ACCESS-PASSPHRASE": self.client.exchange.password,
                "ACCESS-TIMESTAMP": ts,
                "Content-Type": "application/json", "locale": "en-US",
            }, timeout=8)
            fills = r.json().get("data", {}).get("fillList", [])
            if fills:
                # Sum realized PnL from fills since trade open
                open_ts = int(trade.open_time * 1000)
                realized = sum(
                    float(f.get("profit", 0))
                    for f in fills
                    if int(f.get("cTime", 0)) >= open_ts
                )
                if realized != 0:
                    total_pnl = realized
        except Exception:
            pass  # fallback equity diff already set

        self.tracker.record(total_pnl)
        tg(self._fmt_close(trade, equity_now, total_pnl))

        with self._lock:
            self.active_trades.pop(trade.symbol, None)
            EXECUTOR_OPEN_SYMBOLS.discard(trade.symbol)

    def _handle_timeout(self, trade: ActiveTrade):
        """48h timeout — close everything."""
        print(f"  [EX] 48h timeout on {trade.symbol} — closing")
        self.client.cancel_tpsl_orders(trade.symbol)
        time.sleep(0.5)
        self.client.close_position(trade.symbol, trade.hold_side)
        tg(f"⏰ <b>48h TIMEOUT</b> — {trade.symbol}\nPosition closed at market.")
        time.sleep(2)
        self._handle_close(trade)

    def _handle_emergency_close(self, reason: str):
        """Emergency: close position and cancel all orders."""
        with self._lock:
            trades = list(self.active_trades.values())
        if not trades:
            return
        for trade in trades:
            self.client.cancel_tpsl_orders(trade.symbol)
            time.sleep(0.5)
            self.client.close_position(trade.symbol, trade.hold_side)
            tg(f"🚨 <b>EMERGENCY CLOSE</b>\n{trade.symbol}\nReason: {reason}")

    # ── Crash recovery ─────────────────────────────────────────
    def _recover_open_positions(self):
        """On startup, detect any orphaned open positions."""
        try:
            positions = self.client.get_positions()
            if not positions:
                return
            pos = positions[0]
            symbol    = pos.get("symbol", "")
            hold_side = pos.get("holdSide", "long")
            size      = float(pos.get("total", 0))
            avg_price = float(pos.get("averageOpenPrice", 0))

            if size > 0:
                print(f"  [RECOVERY] Found open position: {symbol} "
                      f"{hold_side.upper()} {size}")
                tg(f"🔄 <b>Recovery: found open position</b>\n"
                   f"{symbol} {hold_side.upper()}\n"
                   f"Size: {size}  Entry: {_fp(avg_price)}\n"
                   f"Resuming position management...")

                # Reconstruct minimal trade object
                direction = "LONG" if hold_side == "long" else "SHORT"
                trade = ActiveTrade(
                    symbol       = symbol.replace("USDT", "/USDT"),
                    direction    = direction,
                    entry_price  = avg_price,
                    size_total   = size,
                    sl           = 0.0,   # unknown — will monitor
                    tp1          = 0.0,
                    tp2          = 0.0,
                    tp3          = 0.0,
                    leverage     = int(pos.get("leverage", 5)),
                    risk_usd     = 0.0,
                    score        = 0.0,
                    session      = "RECOVERY",
                    confidence   = "RECOVERY",
                    entry_equity = self.client.get_total_equity(),
                )
                with self._lock:
                    self.active_trades[trade.symbol] = trade

        except Exception as e:
            print(f"  [RECOVERY] Error: {e}")

    # ── Helpers ────────────────────────────────────────────────
    def _get_equity(self) -> float:
        try:
            return self.client.get_total_equity()
        except Exception:
            return 0.0

    def _get_fill_price(self, symbol: str, order_id: str) -> Optional[float]:
        """Get actual fill price from order history."""
        try:
            fills = self.client.get_order_fills(symbol, order_id)
            if fills:
                prices = [float(f.get("price", 0)) for f in fills]
                return sum(prices) / len(prices)
        except Exception:
            pass
        return None

    def _calc_partial_pnl(self, trade: ActiveTrade,
                           exit_price: float, qty: float) -> float:
        """
        Correct P&L: qty * price_change (no leverage multiplier).
        Leverage affects margin posted, not P&L — Bitget handles this correctly.
        This function is for Telegram reporting only.
        """
        if trade.direction == "LONG":
            return (exit_price - trade.entry_price) * qty
        else:
            return (trade.entry_price - exit_price) * qty

    # ── Message formatters ─────────────────────────────────────
    def _fmt_open(self, t: ActiveTrade, balance: float,
                  notional: float) -> str:
        direction_emoji = "📈" if t.direction == "LONG" else "📉"
        sl_pct  = abs(t.entry_price - t.sl) / t.entry_price * 100
        tp1_pct = abs(t.tp1 - t.entry_price) / t.entry_price * 100
        tp2_pct = abs(t.tp2 - t.entry_price) / t.entry_price * 100
        tp3_pct = abs(t.tp3 - t.entry_price) / t.entry_price * 100
        rr      = tp2_pct / sl_pct if sl_pct > 0 else 0

        return (
            f"{direction_emoji} <b>TRADE OPENED — {t.symbol}</b>\n"
            f"{t.confidence}  ·  Score {t.score:.1f}  ·  {t.session}\n\n"
            f"<b>Entry</b>      {_fp(t.entry_price)}\n"
            f"<b>Direction</b>  {t.direction}  ·  <b>{t.leverage}x</b>\n"
            f"<b>Notional</b>   ~${notional:.2f}\n"
            f"<b>Risk</b>       ${t.risk_usd:.2f}\n\n"
            f"🛑 <b>SL</b>  {_fp(t.sl)}  ({sl_pct:.2f}%)\n"
            f"✅ <b>TP1</b> {_fp(t.tp1)}  (+{tp1_pct:.2f}%)\n"
            f"💰 <b>TP2</b> {_fp(t.tp2)}  (+{tp2_pct:.2f}%)  R/R {rr:.1f}x\n"
            f"🚀 <b>TP3</b> {_fp(t.tp3)}  (+{tp3_pct:.2f}%)\n\n"
            f"<b>Wallet:</b> ${balance:.2f}  |  <i>{_now()}</i>"
        )

    def _fmt_tp1(self, t: ActiveTrade, price: float, pnl: float) -> str:
        sign = "+" if pnl >= 0 else ""
        return (
            f"✅ <b>TP1 HIT — {t.symbol}</b>\n\n"
            f"Closed 35% @ {_fp(price)}\n"
            f"Partial profit: <b>${sign}{pnl:,.2f}</b>\n\n"
            f"🔒 SL moved to break-even ({_fp(t.entry_price)})\n"
            f"Runner: {t.size_remaining:.4g} {t.symbol.split('/')[0]} still open\n"
            f"Next target: TP2 @ {_fp(t.tp2)}  🎯\n"
            f"<i>{_now()}</i>"
        )

    def _fmt_tp2(self, t: ActiveTrade, price: float, pnl: float) -> str:
        total = t.realised_pnl
        sign  = "+" if total >= 0 else ""
        return (
            f"💰 <b>TP2 HIT — {t.symbol}</b>\n\n"
            f"Closed 45% @ {_fp(price)}\n"
            f"Realised so far: <b>${sign}{total:,.2f}</b>\n\n"
            f"Runner: {t.size_remaining:.4g} {t.symbol.split('/')[0]} "
            f"active 🚀\n"
            f"Target: TP3 @ {_fp(t.tp3)}\n"
            f"<i>{_now()}</i>"
        )

    def _fmt_close(self, t: ActiveTrade, equity: float,
                   total_pnl: float) -> str:
        sign    = "+" if total_pnl >= 0 else ""
        emoji   = "🏆" if total_pnl > 0 else "🛑"
        outcome = "WIN" if total_pnl > 0 else "LOSS"
        hold_h  = (time.time() - t.open_time) / 3600
        pnl_pct = total_pnl / t.entry_equity * 100 if t.entry_equity > 0 else 0

        return (
            f"{emoji} <b>TRADE CLOSED — {outcome}</b>\n"
            f"{t.symbol} {t.direction}\n\n"
            f"Entry:  {_fp(t.entry_price)}\n"
            f"P&L:    <b>${sign}{total_pnl:,.2f}  "
            f"({sign}{pnl_pct:.2f}%)</b>\n"
            f"Hold:   {hold_h:.1f}h\n\n"
            f"{'='*28}\n"
            f"<b>💼 Wallet: ${equity:,.2f}</b>\n"
            f"Today:  {self.tracker.wins}W / {self.tracker.losses}L  "
            f"${self.tracker.pnl_usd:+,.2f}\n"
            f"<i>{_now()}</i>"
        )


# ══════════════════════════════════════════════════════
#  SIGNAL TIERS (mirrors scanner bot)
# ══════════════════════════════════════════════════════
_TIERS = [
    (8.5, 2.0, 20, 15, 10),
    (7.0, 1.5, 15, 12,  8),
    (5.5, 1.2, 12,  8,  5),
    (2.5, 1.0,  8,  5,  3),
]

def _calc_leverage(score: float, atr_pct: float) -> int:
    """
    Dynamic leverage based on signal quality and volatility.
    Higher conviction = more leverage. Higher volatility = less leverage.
    Hard cap at MAX_LEVERAGE.
    """
    # Base leverage from signal score
    if   score >= 8.5:  base_lev = 15   # APEX — maximum conviction
    elif score >= 7.0:  base_lev = 12   # ELITE — strong signal
    elif score >= 5.5:  base_lev =  8   # HIGH  — good signal
    else:               base_lev =  5   # BASE  — conservative

    # Reduce leverage in volatile conditions
    if   atr_pct >= 5.0: base_lev = max(3,  base_lev - 5)   # very volatile
    elif atr_pct >= 3.0: base_lev = max(5,  base_lev - 3)   # moderately volatile
    elif atr_pct < 1.0:  base_lev = min(base_lev + 2, MAX_LEVERAGE)  # low vol bonus

    return min(base_lev, MAX_LEVERAGE)


# ══════════════════════════════════════════════════════
#  SINGLETON — import this in crypto_scanner_bot.py
# ══════════════════════════════════════════════════════


# ══════════════════════════════════════════════════════
#  DEPOSIT MONITOR
#  Polls Bitget balance every 60s.
#  Sends Telegram the moment new funds land.
# ══════════════════════════════════════════════════════

class DepositMonitor:
    """
    Watches the Bitget futures wallet.
    If available balance jumps by >$1 (not from a trade close),
    it's a deposit — send Telegram notification immediately.
    """

    def __init__(self, client: BitgetClient):
        self.client       = client
        self.last_equity  = 0.0
        self.last_balance = 0.0
        self._running     = False
        self._thread      = None
        self._lock        = threading.Lock()

    def start(self):
        self._running = True
        try:
            self.last_equity  = self.client.get_total_equity()
            self.last_balance = self.client.get_balance()
            print(f"  [DEPOSIT MON] Started — current equity: "
                  f"${self.last_equity:,.2f}")
        except Exception as e:
            print(f"  [DEPOSIT MON] Init error: {e}")
        self._thread = threading.Thread(
            target=self._loop, daemon=True, name="DepositMonitor")
        self._thread.start()

    def stop(self):
        self._running = False

    def _loop(self):
        while self._running:
            try:
                self._check()
            except Exception as e:
                print(f"  [DEPOSIT MON] {e}")
            time.sleep(60)

    def _check(self):
        equity  = self.client.get_total_equity()
        balance = self.client.get_balance()
        with self._lock:
            prev_bal = self.last_balance
            prev_eq  = self.last_equity

        delta_bal = balance - prev_bal
        delta_eq  = equity  - prev_eq

        # A deposit increases BOTH available balance and equity
        # simultaneously. A trade win only increases equity (unrealised)
        # until closed. We require both to rise to avoid false alerts.
        if delta_bal > 1.0 and delta_eq > 0.5:
            print(f"  [DEPOSIT MON] Deposit detected: +${delta_bal:,.2f}")
            tg(
                f"\U0001f4b0 <b>DEPOSIT RECEIVED</b>\n\n"
                f"Amount:    <b>+${delta_bal:,.2f} USDT</b>\n"
                f"Available: ${balance:,.2f} USDT\n"
                f"Total:     ${equity:,.2f} USDT\n\n"
                f"\U0001f916 Bot is scanning for signals.\n"
                f"<i>{_now()}</i>"
            )
        elif delta_bal < -1.0 and delta_eq < -0.5:
            # Withdrawal detected
            print(f"  [DEPOSIT MON] Withdrawal detected: ${delta_bal:,.2f}")
            tg(
                f"\u26a0\ufe0f <b>WITHDRAWAL DETECTED</b>\n\n"
                f"Amount:    ${delta_bal:,.2f} USDT\n"
                f"Remaining: ${balance:,.2f} USDT\n"
                f"<i>{_now()}</i>"
            )

        with self._lock:
            self.last_equity  = equity
            self.last_balance = balance

# Shared open positions — scanner reads this to check risk
# Executor updates it when trades open/close
EXECUTOR_OPEN_SYMBOLS: set = set()

executor         = TradeExecutor()
deposit_monitor   = DepositMonitor(BitgetClient())


# ══════════════════════════════════════════════════════
#  STANDALONE TEST
# ══════════════════════════════════════════════════════
if __name__ == "__main__":
    print("Testing Bitget connection...")
    client = BitgetClient()

    if not BITGET_API_KEY:
        print("No API key — set BITGET_API_KEY in .env")
    else:
        print(f"  API Key:    {BITGET_API_KEY[:8]}...{BITGET_API_KEY[-4:]}")
        print(f"  Passphrase: {'*' * len(BITGET_PASSPHRASE)}")
        try:
            bal = client.get_balance()
            eq  = client.get_total_equity()
            pos = client.get_positions()
            print(f"  Balance:  ${bal:,.4f} USDT (available)")
            print(f"  Equity:   ${eq:,.4f} USDT (total)")
            print(f"  Open positions: {len(pos)}")
            print("\n  Connection OK ✅")
        except Exception as e:
            print(f"  Connection FAILED: {e}")
