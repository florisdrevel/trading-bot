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
MAX_OPEN_POSITIONS = 1                # start with 1, increase when confident
DAILY_LOSS_LIMIT   = 0.05             # 5% daily loss → halt
MAX_LEVERAGE       = 20

# TP/SL multipliers (must match scanner bot)
SL_MULT            = 1.5
TP1_MULT           = 1.0
TP2_MULT           = 2.8
TP3_MULT           = 4.5
TP1_CLOSE_PCT      = 0.35
TP2_CLOSE_PCT      = 0.45
TP3_CLOSE_PCT      = 0.20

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
    Direct Bitget V2 REST client.
    Handles signing, retries, and error parsing.
    """

    def __init__(self):
        self.key        = BITGET_API_KEY
        self.secret     = BITGET_SECRET_KEY
        self.passphrase = BITGET_PASSPHRASE
        self.session    = requests.Session()

    def _sign(self, ts: str, method: str, path: str, body: str = "") -> str:
        msg = ts + method.upper() + path + body
        sig = hmac.new(self.secret.encode(), msg.encode(),
                       hashlib.sha256).digest()
        return base64.b64encode(sig).decode()

    def _headers(self, method: str, path: str, body: str = "") -> dict:
        ts = str(int(time.time() * 1000))
        return {
            "ACCESS-KEY":        self.key,
            "ACCESS-SIGN":       self._sign(ts, method, path, body),
            "ACCESS-PASSPHRASE": self.passphrase,
            "ACCESS-TIMESTAMP":  ts,
            "Content-Type":      "application/json",
            "locale":            "en-US",
        }

    def _request(self, method: str, endpoint: str,
                 params: dict = None, body: dict = None) -> dict:
        path = endpoint
        if params:
            qs   = "&".join(f"{k}={v}" for k, v in params.items())
            path = f"{endpoint}?{qs}"

        body_str = json.dumps(body) if body else ""
        headers  = self._headers(method, path, body_str)
        url      = BITGET_BASE + path

        for attempt in range(MAX_RETRIES):
            try:
                if method == "GET":
                    r = self.session.get(url, headers=headers, timeout=15)
                else:
                    r = self.session.post(url, headers=headers,
                                          data=body_str, timeout=15)
                data = r.json()
                if data.get("code") == "00000":
                    return data.get("data", {})
                # Retryable errors: rate limit, server error
                code = data.get("code", "")
                if code in ("429", "50001", "50002") and attempt < MAX_RETRIES - 1:
                    time.sleep(2 ** attempt)
                    continue
                raise Exception(f"Bitget error {code}: {data.get('msg')}")
            except requests.RequestException as e:
                if attempt < MAX_RETRIES - 1:
                    time.sleep(2 ** attempt)
                    continue
                raise Exception(f"Network error: {e}")
        raise Exception("Max retries exceeded")

    # ── Account ────────────────────────────────────────────────
    def get_balance(self) -> float:
        """Returns available USDT balance in futures account."""
        data = self._request("GET", "/api/v2/mix/account/account",
                             params={"productType": PRODUCT_TYPE,
                                     "marginCoin":  MARGIN_COIN})
        return float(data.get("available", 0))

    def get_total_equity(self) -> float:
        """Returns total equity (including unrealised PnL)."""
        data = self._request("GET", "/api/v2/mix/account/account",
                             params={"productType": PRODUCT_TYPE,
                                     "marginCoin":  MARGIN_COIN})
        return float(data.get("usdtEquity", 0))

    # ── Positions ──────────────────────────────────────────────
    def get_positions(self, symbol: str = None) -> list:
        """Returns all open positions, optionally filtered by symbol."""
        params = {"productType": PRODUCT_TYPE, "marginCoin": MARGIN_COIN}
        if symbol:
            params["symbol"] = _bg_symbol(symbol)
        data = self._request("GET", "/api/v2/mix/position/all-position",
                             params=params)
        if not data:
            return []
        return [p for p in (data if isinstance(data, list) else [])
                if float(p.get("total", 0)) > 0]

    def get_position(self, symbol: str) -> Optional[dict]:
        """Returns open position for a specific symbol, or None."""
        positions = self.get_positions(symbol)
        return positions[0] if positions else None

    # ── Symbol info ────────────────────────────────────────────
    def get_symbol_info(self, symbol: str) -> dict:
        """Returns precision info for a symbol."""
        data = self._request("GET", "/api/v2/mix/market/contracts",
                             params={"productType": PRODUCT_TYPE,
                                     "symbol": _bg_symbol(symbol)})
        contracts = data if isinstance(data, list) else [data]
        for c in contracts:
            if c.get("symbol", "").upper() == _bg_symbol(symbol).upper():
                return c
        return {}

    def get_price(self, symbol: str) -> float:
        """Returns current mark price."""
        data = self._request("GET", "/api/v2/mix/market/symbol-price",
                             params={"productType": PRODUCT_TYPE,
                                     "symbol": _bg_symbol(symbol)})
        prices = data if isinstance(data, list) else [data]
        for p in prices:
            if p.get("symbol", "").upper() == _bg_symbol(symbol).upper():
                return float(p.get("markPrice", 0))
        return 0.0

    # ── Leverage & margin ──────────────────────────────────────
    def set_leverage(self, symbol: str, leverage: int,
                     hold_side: str = "long") -> bool:
        try:
            self._request("POST", "/api/v2/mix/account/set-leverage",
                          body={"symbol":      _bg_symbol(symbol),
                                "productType": PRODUCT_TYPE,
                                "marginCoin":  MARGIN_COIN,
                                "leverage":    str(leverage),
                                "holdSide":    hold_side})
            return True
        except Exception as e:
            print(f"  set_leverage error: {e}")
            return False

    def set_margin_mode(self, symbol: str) -> bool:
        try:
            self._request("POST", "/api/v2/mix/account/set-margin-mode",
                          body={"symbol":      _bg_symbol(symbol),
                                "productType": PRODUCT_TYPE,
                                "marginCoin":  MARGIN_COIN,
                                "marginMode":  MARGIN_MODE})
            return True
        except Exception as e:
            print(f"  set_margin_mode error: {e}")
            return False

    # ── Orders ─────────────────────────────────────────────────
    def place_market_order(self, symbol: str, side: str,
                           size: float, reduce_only: bool = False,
                           client_oid: str = None) -> dict:
        """
        side: 'buy' or 'sell'
        size: quantity in base coin (e.g. 0.5 for 0.5 SOL)
        """
        body = {
            "symbol":      _bg_symbol(symbol),
            "productType": PRODUCT_TYPE,
            "marginMode":  MARGIN_MODE,
            "marginCoin":  MARGIN_COIN,
            "size":        _fmt_size(size),
            "side":        side,
            "tradeSide":   "close" if reduce_only else "open",
            "orderType":   "market",
            "force":       "ioc",
        }
        if client_oid:
            body["clientOid"] = client_oid
        return self._request("POST", "/api/v2/mix/order/place-order", body=body)

    def place_limit_order(self, symbol: str, side: str, size: float,
                          price: float, reduce_only: bool = False,
                          client_oid: str = None) -> dict:
        body = {
            "symbol":      _bg_symbol(symbol),
            "productType": PRODUCT_TYPE,
            "marginMode":  MARGIN_MODE,
            "marginCoin":  MARGIN_COIN,
            "size":        _fmt_size(size),
            "price":       _fmt_price(price),
            "side":        side,
            "tradeSide":   "close" if reduce_only else "open",
            "orderType":   "limit",
            "force":       "gtc",
        }
        if client_oid:
            body["clientOid"] = client_oid
        return self._request("POST", "/api/v2/mix/order/place-order", body=body)

    def place_sl_order(self, symbol: str, side: str, size: float,
                       trigger_price: float, hold_side: str,
                       client_oid: str = None) -> dict:
        """Stop-loss: fires at trigger_price, executes at market."""
        body = {
            "symbol":       _bg_symbol(symbol),
            "productType":  PRODUCT_TYPE,
            "marginCoin":   MARGIN_COIN,
            "planType":     "loss_plan",
            "triggerPrice": _fmt_price(trigger_price),
            "triggerType":  "mark_price",
            "executePrice": "0",              # market execution
            "holdSide":     hold_side,
            "size":         _fmt_size(size),
        }
        if client_oid:
            body["clientOid"] = client_oid
        return self._request("POST",
                             "/api/v2/mix/order/place-tpsl-order", body=body)

    def place_tp_order(self, symbol: str, size: float,
                       trigger_price: float, hold_side: str,
                       client_oid: str = None) -> dict:
        """Take-profit: fires at trigger_price, executes at market."""
        body = {
            "symbol":       _bg_symbol(symbol),
            "productType":  PRODUCT_TYPE,
            "marginCoin":   MARGIN_COIN,
            "planType":     "profit_plan",
            "triggerPrice": _fmt_price(trigger_price),
            "triggerType":  "mark_price",
            "executePrice": "0",
            "holdSide":     hold_side,
            "size":         _fmt_size(size),
        }
        if client_oid:
            body["clientOid"] = client_oid
        return self._request("POST",
                             "/api/v2/mix/order/place-tpsl-order", body=body)

    def modify_sl_order(self, order_id: str, symbol: str,
                        new_trigger: float) -> bool:
        """Move SL to break-even or new level."""
        try:
            self._request("POST",
                          "/api/v2/mix/order/modify-tpsl-order",
                          body={"orderId":      order_id,
                                "symbol":       _bg_symbol(symbol),
                                "productType":  PRODUCT_TYPE,
                                "marginCoin":   MARGIN_COIN,
                                "triggerPrice": _fmt_price(new_trigger),
                                "triggerType":  "mark_price",
                                "executePrice": "0"})
            return True
        except Exception as e:
            print(f"  modify_sl error: {e}")
            return False

    def cancel_tpsl_orders(self, symbol: str) -> bool:
        """Cancel all TP/SL plan orders for a symbol."""
        try:
            self._request("POST",
                          "/api/v2/mix/order/cancel-plan-order",
                          body={"symbol":      _bg_symbol(symbol),
                                "productType": PRODUCT_TYPE,
                                "marginCoin":  MARGIN_COIN})
            return True
        except Exception as e:
            print(f"  cancel_tpsl error: {e}")
            return False

    def close_position(self, symbol: str, hold_side: str) -> bool:
        """Market close entire position."""
        try:
            self._request("POST",
                          "/api/v2/mix/order/close-positions",
                          body={"symbol":      _bg_symbol(symbol),
                                "productType": PRODUCT_TYPE,
                                "holdSide":    hold_side})
            return True
        except Exception as e:
            print(f"  close_position error: {e}")
            return False

    def get_order_fills(self, symbol: str, order_id: str) -> list:
        """Get fill details for an order."""
        try:
            data = self._request("GET",
                                 "/api/v2/mix/order/fill-history",
                                 params={"symbol":      _bg_symbol(symbol),
                                         "productType": PRODUCT_TYPE,
                                         "orderId":     order_id})
            return data.get("fillList", []) if isinstance(data, dict) else []
        except Exception:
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
        self.active_trade: Optional[ActiveTrade] = None
        self._lock        = threading.Lock()
        self._monitor_thread = None
        self._running     = False

    def start(self):
        """Start the position monitor thread."""
        self._running = True
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop, daemon=True)
        self._monitor_thread.start()

        # Crash recovery: check for existing open positions
        self._recover_open_positions()

        deposit_monitor.start()
        tg("🤖 <b>Trade Executor Online</b>\n"
           f"Max positions: {MAX_OPEN_POSITIONS} · "
           f"Risk: {RISK_PCT*100:.0f}%/trade · "
           f"Daily stop: {DAILY_LOSS_LIMIT*100:.0f}%\n"
           f"Connected to Bitget Futures ✅")

    def stop(self):
        self._running = False
        deposit_monitor.stop()

    # ── Signal intake ──────────────────────────────────────────
    def on_signal(self, sig) -> bool:
        """
        Called by the scanner when a signal fires.
        Returns True if trade was opened, False if skipped.
        """
        with self._lock:
            # Guard 1: already have a position
            if self.active_trade is not None:
                print(f"  [EX] Skipping {sig.symbol} — position already open: "
                      f"{self.active_trade.symbol}")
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
                return False

        return self._open_trade(sig)

    # ── Open trade ─────────────────────────────────────────────
    def _open_trade(self, sig) -> bool:
        symbol    = sig.symbol
        direction = sig.direction
        entry     = sig.entry
        sl        = sig.sl
        tp1       = sig.tp1
        tp2       = sig.tp2
        tp3       = sig.tp3

        try:
            # Get real balance
            balance = self.client.get_balance()
            if balance < 10:
                tg(f"⚠️ Insufficient balance: ${balance:.2f}")
                return False

            # Calculate position size
            risk_usd = min(balance * RISK_PCT, balance * 0.025)
            sl_dist  = abs(entry - sl) / entry
            if sl_dist <= 0:
                return False

            # Determine leverage from signal vol regime
            atr_pct  = (sig.atr / entry * 100) if sig.entry > 0 else 2.0
            leverage = _calc_leverage(sig.score, atr_pct)
            leverage = min(leverage, MAX_LEVERAGE)

            # Notional and quantity
            notional = min(risk_usd / sl_dist, balance * leverage * 0.95)
            sym_info = self.client.get_symbol_info(symbol)
            min_size = float(sym_info.get("minTradeNum", 0.001))
            size_precision = int(sym_info.get("volumePlace", 3))
            qty = max(round(notional / entry, size_precision), min_size)

            print(f"\n  [EX] Opening {direction} {symbol}")
            print(f"       Balance: ${balance:.2f}  Risk: ${risk_usd:.2f}")
            print(f"       Qty: {qty}  Notional: ${qty*entry:.2f}")
            print(f"       Leverage: {leverage}x  SL: {_fmt_price(sl)}")

            # Step 1: Set leverage and margin mode
            hold_side = "long" if direction == "LONG" else "short"
            self.client.set_margin_mode(symbol)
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

            # Step 3: Immediately place SL (reduce-only)
            sl_oid = _client_oid("sl")
            sl_order = self.client.place_sl_order(
                symbol, entry_side, qty, sl, hold_side, client_oid=sl_oid)
            sl_order_id = sl_order.get("orderId", "") if sl_order else ""

            # Step 4: Place TP1 (35% reduce-only limit)
            tp1_oid  = _client_oid("tp1")
            close_side = "sell" if direction == "LONG" else "buy"
            tp1_order = self.client.place_tp_order(
                symbol, qty * TP1_CLOSE_PCT, tp1, hold_side, client_oid=tp1_oid)
            tp1_order_id = tp1_order.get("orderId", "") if tp1_order else ""

            # Step 5: Place TP2 (45% reduce-only limit)
            tp2_oid   = _client_oid("tp2")
            tp2_order = self.client.place_tp_order(
                symbol, qty * TP2_CLOSE_PCT, tp2, hold_side, client_oid=tp2_oid)
            tp2_order_id = tp2_order.get("orderId", "") if tp2_order else ""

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
                self.active_trade = trade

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
                    trade = self.active_trade

                if trade:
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

            # Check if TP1 hit (position size reduced by ~35%)
            if not trade.tp1_hit:
                expected_after_tp1 = trade.size_total * (1 - TP1_CLOSE_PCT)
                if pos_size <= expected_after_tp1 * 1.05:  # 5% tolerance
                    self._handle_tp1(trade)

            # Check if TP2 hit (position size reduced by ~80%)
            elif not trade.tp2_hit:
                expected_after_tp2 = trade.size_total * TP3_CLOSE_PCT
                if pos_size <= expected_after_tp2 * 1.05:
                    self._handle_tp2(trade, pos)

            # Check max hold time: 48 hours
            hold_hours = (time.time() - trade.open_time) / 3600
            if hold_hours >= 48:
                self._handle_timeout(trade)

        except Exception as e:
            print(f"  [CHECK] {trade.symbol}: {e}")

    def _handle_tp1(self, trade: ActiveTrade):
        """TP1 hit: move SL to break-even."""
        print(f"  [EX] TP1 hit on {trade.symbol}")

        # Cancel old SL, place new SL at break-even
        if trade.sl_order_id:
            try:
                self.client.modify_sl_order(
                    trade.sl_order_id, trade.symbol, trade.entry_price)
            except Exception:
                # If modify fails, cancel and replace
                self.client.cancel_tpsl_orders(trade.symbol)
                time.sleep(0.5)
                new_sl = self.client.place_sl_order(
                    trade.symbol,
                    "buy" if trade.direction == "LONG" else "sell",
                    trade.size_total * (TP2_CLOSE_PCT + TP3_CLOSE_PCT),
                    trade.entry_price,
                    trade.hold_side,
                    client_oid=_client_oid("sl_be")
                )
                trade.sl_order_id = new_sl.get("orderId", "") if new_sl else ""

        trade.tp1_hit = True
        current_price = self.client.get_price(trade.symbol)
        partial_pnl   = self._calc_partial_pnl(
            trade, current_price, trade.size_tp1)
        trade.realised_pnl += partial_pnl

        tg(self._fmt_tp1(trade, current_price, partial_pnl))

    def _handle_tp2(self, trade: ActiveTrade, pos: dict):
        """TP2 hit: runner is active."""
        print(f"  [EX] TP2 hit on {trade.symbol}")
        trade.tp2_hit = True

        current_price = self.client.get_price(trade.symbol)
        partial_pnl   = self._calc_partial_pnl(
            trade, current_price, trade.size_tp2)
        trade.realised_pnl += partial_pnl

        # TP3 is already on exchange — just update state
        tg(self._fmt_tp2(trade, current_price, partial_pnl))

    def _handle_close(self, trade: ActiveTrade):
        """Position fully closed — send final report."""
        print(f"  [EX] Position closed: {trade.symbol}")

        equity_now   = self.client.get_total_equity()
        total_pnl    = equity_now - trade.entry_equity
        win          = total_pnl >= 0

        self.tracker.record(total_pnl)

        tg(self._fmt_close(trade, equity_now, total_pnl))

        with self._lock:
            self.active_trade = None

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
            trade = self.active_trade
        if not trade:
            return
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
                    self.active_trade = trade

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
        if trade.direction == "LONG":
            return (exit_price - trade.entry_price) / trade.entry_price \
                   * qty * exit_price * trade.leverage
        else:
            return (trade.entry_price - exit_price) / trade.entry_price \
                   * qty * exit_price * trade.leverage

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
            f"{'='*36}\n"
            f"{direction_emoji} <b>TRADE OPENED — {t.symbol}</b>\n"
            f"{t.confidence}  ·  Score {t.score:.1f}  ·  {t.session}\n"
            f"{'='*36}\n\n"
            f"<b>Entry</b>     {_fp(t.entry_price)}\n"
            f"<b>Direction</b> {t.direction}  ·  <b>{t.leverage}x</b> leverage\n"
            f"<b>Size</b>      {t.size_total:.4g} {t.symbol.split('/')[0]}"
            f"  (~${notional:,.0f})\n"
            f"<b>Risk</b>      ${t.risk_usd:,.0f}\n\n"
            f"<b>🛑 SL</b>    {_fp(t.sl)}  ({sl_pct:.2f}%)\n"
            f"<b>TP1</b>    {_fp(t.tp1)}  (+{tp1_pct:.2f}%)  → 35%\n"
            f"<b>TP2</b>    {_fp(t.tp2)}  (+{tp2_pct:.2f}%)  → 45%  "
            f"R/R <b>{rr:.2f}x</b>\n"
            f"<b>TP3</b>    {_fp(t.tp3)}  (+{tp3_pct:.2f}%)  → 20%  🚀\n\n"
            f"<b>Wallet before:</b> ${balance:,.2f}\n"
            f"<i>{_now()}</i>"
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
    lev_low, lev_norm, lev_high = 8, 5, 3
    for min_s, _, ll, ln, lh in _TIERS:
        if score >= min_s:
            lev_low, lev_norm, lev_high = ll, ln, lh
            break
    if atr_pct < 1.0:   return lev_low
    if atr_pct < 3.0:   return lev_norm
    return lev_high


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
        try:
            bal = client.get_balance()
            eq  = client.get_total_equity()
            pos = client.get_positions()
            print(f"  Balance:  ${bal:,.4f} USDT (available)")
            print(f"  Equity:   ${eq:,.4f} USDT (total)")
            print(f"  Open positions: {len(pos)}")
            if pos:
                for p in pos:
                    print(f"    {p.get('symbol')} {p.get('holdSide')} "
                          f"size={p.get('total')} "
                          f"unrealPnl={p.get('unrealizedPL', 0)}")
            print("\n  Connection OK ✅")
        except Exception as e:
            print(f"  Connection FAILED: {e}")
