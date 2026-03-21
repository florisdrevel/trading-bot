"""
╔══════════════════════════════════════════════════════════════════════════╗
║     BITGET FUTURES EXECUTION ENGINE  v1.0                            ║
║     Autonomous trade execution · Full position lifecycle mgmt        ║
║     Entry · SL · TP1/TP2/TP3 · Break-even · Telegram updates        ║
╚══════════════════════════════════════════════════════════════════════════╝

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
  - Max 5 open positions at a time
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

# ══════════════════════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════════════════════
BITGET_API_KEY     = os.getenv("BITGET_API_KEY", "")
BITGET_SECRET_KEY  = os.getenv("BITGET_SECRET_KEY", "")
BITGET_PASSPHRASE  = os.getenv("BITGET_PASSPHRASE", "")
TELEGRAM_TOKEN     = os.getenv("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID   = os.getenv("TELEGRAM_CHAT_ID", "")

BITGET_BASE        = "https://api.bitget.com"
PRODUCT_TYPE       = "USDT-FUTURES"
MARGIN_COIN        = "USDT"
MARGIN_MODE        = "crossed"

# Risk config
RISK_PCT           = 0.01             # 1% account per trade
MAX_OPEN_POSITIONS = 5                # 5 concurrent positions
DAILY_LOSS_LIMIT   = 0.05             # 5% daily loss → halt
MAX_LEVERAGE       = 20

# TP/SL multipliers
SL_MULT            = 1.5
TP1_MULT           = 1.0
TP2_MULT           = 3.5
TP3_MULT           = 5.0
TP1_CLOSE_PCT      = 0.25
TP2_CLOSE_PCT      = 0.35
TP3_CLOSE_PCT      = 0.40

MONITOR_INTERVAL   = 10
ORDER_TIMEOUT      = 30
MAX_RETRIES        = 3


# ══════════════════════════════════════════════════════════════════════
#  TELEGRAM
# ══════════════════════════════════════════════════════════════════════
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


# ══════════════════════════════════════════════════════════════════════
#  HELPERS
# ══════════════════════════════════════════════════════════════════════
def _bg_symbol(symbol: str) -> str:
    return symbol.replace("/", "").replace(":USDT", "").upper()

def _fmt_price(p: float) -> str:
    if p >= 1000: return f"{p:.2f}"
    if p >= 1:    return f"{p:.4f}"
    if p >= 0.01: return f"{p:.6f}"
    return f"{p:.8f}"

def _fmt_size(s: float) -> str:
    return f"{s:.6f}".rstrip("0").rstrip(".")

def _fp(p: float) -> str:
    if p >= 1000: return f"${p:,.2f}"
    if p >= 1:    return f"${p:.4f}"
    if p >= 0.01: return f"${p:.5f}"
    return f"${p:.8f}"

def _now() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M UTC")

def _client_oid(prefix: str) -> str:
    return f"{prefix}_{int(time.time()*1000) % 10**12}"


# ══════════════════════════════════════════════════════════════════════
#  BITGET CLIENT
# ══════════════════════════════════════════════════════════════════════
class BitgetClient:
    def __init__(self):
        self.key        = BITGET_API_KEY
        self.secret     = BITGET_SECRET_KEY
        self.passphrase = BITGET_PASSPHRASE
        self.session    = requests.Session()

    def _sign(self, ts: str, method: str, path: str, body: str = "") -> str:
        msg = ts + method.upper() + path + body
        sig = hmac.new(self.secret.encode(), msg.encode(), hashlib.sha256).digest()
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
                    r = self.session.post(url, headers=headers, data=body_str, timeout=15)
                data = r.json()
                if data.get("code") == "00000":
                    return data.get("data", {})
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

    def get_funding_rate(self, symbol: str) -> float:
        """Get current funding rate for symbol. Returns 8h rate as decimal."""
        try:
            sym = _bg_symbol(symbol)
            data = self._request("GET", "/api/v2/mix/market/current-fund-rate",
                                  params={"symbol": sym, "productType": PRODUCT_TYPE})
            if isinstance(data, list) and data:
                return float(data[0].get("fundingRate", 0) or 0)
            return float(data.get("fundingRate", 0) or 0)
        except Exception:
            return 0.0

    def get_balance(self) -> float:
        try:
            bal = self.exchange.fetch_balance({"type": "swap"})
            return float(bal.get("USDT", {}).get("free", 0) or 0)
        except Exception:
            try:
                data = self._request("GET", "/api/v2/mix/account/accounts",
                                     params={"productType": PRODUCT_TYPE})
                if isinstance(data, list):
                    for acct in data:
                        if acct.get("marginCoin", "").upper() == "USDT":
                            return float(acct.get("available", 0) or 0)
            except Exception:
                pass
        return 0.0

    def get_total_equity(self) -> float:
        # Use /api/v2/mix/account/accounts (plural) — returns all margin coins
        data = self._request("GET", "/api/v2/mix/account/accounts",
                             params={"productType": PRODUCT_TYPE})
        if isinstance(data, list):
            for acct in data:
                if acct.get("marginCoin", "").upper() == "USDT":
                    return float(acct.get("usdtEquity", 0) or acct.get("equity", 0))
        return float(data.get("usdtEquity", 0) if isinstance(data, dict) else 0)

    def get_positions(self, symbol: str = None) -> list:
        params = {"productType": PRODUCT_TYPE, "marginCoin": MARGIN_COIN}
        if symbol:
            params["symbol"] = _bg_symbol(symbol)
        data = self._request("GET", "/api/v2/mix/position/all-position", params=params)
        if not data:
            return []
        return [p for p in (data if isinstance(data, list) else [])
                if float(p.get("total", 0)) > 0]

    def get_position(self, symbol: str) -> Optional[dict]:
        positions = self.get_positions(symbol)
        return positions[0] if positions else None

    def get_symbol_info(self, symbol: str) -> dict:
        data = self._request("GET", "/api/v2/mix/market/contracts",
                             params={"productType": PRODUCT_TYPE, "symbol": _bg_symbol(symbol)})
        contracts = data if isinstance(data, list) else [data]
        for c in contracts:
            if c.get("symbol", "").upper() == _bg_symbol(symbol).upper():
                return c
        return {}

    def get_price(self, symbol: str) -> float:
        data = self._request("GET", "/api/v2/mix/market/symbol-price",
                             params={"productType": PRODUCT_TYPE, "symbol": _bg_symbol(symbol)})
        prices = data if isinstance(data, list) else [data]
        for p in prices:
            if p.get("symbol", "").upper() == _bg_symbol(symbol).upper():
                return float(p.get("markPrice", 0))
        return 0.0

    def set_leverage(self, symbol: str, leverage: int, hold_side: str = "long") -> bool:
        try:
            self._request("POST", "/api/v2/mix/account/set-leverage",
                          body={"symbol": _bg_symbol(symbol), "productType": PRODUCT_TYPE,
                                "marginCoin": MARGIN_COIN, "leverage": str(leverage),
                                "holdSide": hold_side})
            return True
        except Exception as e:
            print(f"  set_leverage error: {e}")
            return False

    def set_margin_mode(self, symbol: str) -> bool:
        try:
            self._request("POST", "/api/v2/mix/account/set-margin-mode",
                          body={"symbol": _bg_symbol(symbol), "productType": PRODUCT_TYPE,
                                "marginCoin": MARGIN_COIN, "marginMode": MARGIN_MODE})
            return True
        except Exception as e:
            print(f"  set_margin_mode error: {e}")
            return False

    def place_limit_order(self, symbol: str, side: str, size: float,
                          price: float, reduce_only: bool = False,
                          client_oid: str = None) -> dict:
        sym_info    = self.get_symbol_info(symbol)
        price_place = int(sym_info.get("pricePlace", 4))
        body = {"symbol": _bg_symbol(symbol), "productType": PRODUCT_TYPE,
                "marginMode": MARGIN_MODE, "marginCoin": MARGIN_COIN,
                "size": _fmt_size(size),
                "price": f"{price:.{price_place}f}",
                "side": side,
                "orderType": "limit",
                "force": "gtc"}
        if reduce_only:
            body["reduceOnly"] = "YES"
        if client_oid:
            body["clientOid"] = client_oid
        return self._request("POST", "/api/v2/mix/order/place-order", body=body)

    def place_market_order(self, symbol: str, side: str, size: float,
                           reduce_only: bool = False, client_oid: str = None) -> dict:
        body = {"symbol": _bg_symbol(symbol), "productType": PRODUCT_TYPE,
                "marginMode": MARGIN_MODE, "marginCoin": MARGIN_COIN,
                "size": _fmt_size(size), "side": side,
                "orderType": "market"}
        if reduce_only:
            body["reduceOnly"] = "YES"
        if client_oid:
            body["clientOid"] = client_oid
        return self._request("POST", "/api/v2/mix/order/place-order", body=body)

    def place_sl_order(self, symbol: str, size: float, trigger_price: float,
                       hold_side: str, client_oid: str = None) -> dict:
        """SL using native Bitget TPSL — holdSide must be 'buy' or 'sell' for one-way mode."""
        hs = "buy" if hold_side == "long" else "sell"
        # Get price precision
        try:
            sym_info    = self.get_symbol_info(symbol)
            price_place = int(sym_info.get("pricePlace", 4))
            vol_place   = int(sym_info.get("volumePlace", 0))
            price_str   = f"{trigger_price:.{price_place}f}"
            size_str    = f"{size:.{vol_place}f}"
        except Exception:
            price_str = _fmt_price(trigger_price)
            size_str  = _fmt_size(size)
        body = {"symbol": _bg_symbol(symbol), "productType": PRODUCT_TYPE,
                "marginCoin": MARGIN_COIN, "planType": "loss_plan",
                "triggerPrice": price_str, "triggerType": "mark_price",
                "executePrice": "0", "holdSide": hs, "size": size_str}
        if client_oid:
            body["clientOid"] = client_oid
        return self._request("POST", "/api/v2/mix/order/place-tpsl-order", body=body)

    def place_tp_order(self, symbol: str, size: float, trigger_price: float,
                       hold_side: str, client_oid: str = None) -> dict:
        """
        Partial TP using a reduce-only limit order.
        TPSL orders on one-way mode close the FULL position regardless of size.
        A reduce-only limit order closes exactly the specified size.
        """
        # Close side is opposite to hold side
        close_side = "sell" if hold_side == "long" else "buy"
        try:
            sym_info    = self.get_symbol_info(symbol)
            price_place = int(sym_info.get("pricePlace", 4))
            vol_place   = int(sym_info.get("volumePlace", 0))
            price_str   = f"{trigger_price:.{price_place}f}"
            size_str    = f"{size:.{vol_place}f}"
        except Exception:
            price_str = _fmt_price(trigger_price)
            size_str  = _fmt_size(size)
        body = {
            "symbol":      _bg_symbol(symbol),
            "productType": PRODUCT_TYPE,
            "marginMode":  MARGIN_MODE,
            "marginCoin":  MARGIN_COIN,
            "size":        size_str,
            "price":       price_str,
            "side":        close_side,
            "orderType":   "limit",
            "force":       "gtc",
            "reduceOnly":  "YES",
        }
        if client_oid:
            body["clientOid"] = client_oid
        print(f"  [EX] Placing partial TP limit: {close_side} {size_str} @ {price_str}")
        return self._request("POST", "/api/v2/mix/order/place-order", body=body)

    def cancel_tpsl_orders(self, symbol: str) -> bool:
        try:
            self._request("POST", "/api/v2/mix/order/cancel-plan-order",
                          body={"symbol": _bg_symbol(symbol), "productType": PRODUCT_TYPE,
                                "marginCoin": MARGIN_COIN})
            return True
        except Exception as e:
            print(f"  cancel_tpsl error: {e}")
            return False

    def close_position(self, symbol: str, hold_side: str) -> bool:
        try:
            self._request("POST", "/api/v2/mix/order/close-positions",
                          body={"symbol": _bg_symbol(symbol), "productType": PRODUCT_TYPE,
                                "holdSide": hold_side})
            return True
        except Exception as e:
            print(f"  close_position error: {e}")
            return False

    def get_order_fills(self, symbol: str, order_id: str) -> list:
        try:
            data = self._request("GET", "/api/v2/mix/order/fill-history",
                                 params={"symbol": _bg_symbol(symbol),
                                         "productType": PRODUCT_TYPE, "orderId": order_id})
            return data.get("fillList", []) if isinstance(data, dict) else []
        except Exception:
            return []


# ══════════════════════════════════════════════════════════════════════
#  TRADE STATE
# ══════════════════════════════════════════════════════════════════════
@dataclass
class ActiveTrade:
    symbol:      str
    direction:   str
    entry_price: float
    size_total:  float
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
    realised_pnl:float = 0.0
    entry_equity:float = 0.0

    @property
    def hold_side(self) -> str:
        return "long" if self.direction == "LONG" else "short"

    @property
    def size_tp1(self) -> float:
        return round(self.size_total * TP1_CLOSE_PCT, 6)

    @property
    def size_tp2(self) -> float:
        return round(self.size_total * TP2_CLOSE_PCT, 6)

    @property
    def size_remaining(self) -> float:
        closed = (self.size_tp1 if self.tp1_hit else 0) +                  (self.size_tp2 if self.tp2_hit else 0)
        return max(round(self.size_total - closed, 6), 0)


# ══════════════════════════════════════════════════════════════════════
#  DAILY TRACKER
# ══════════════════════════════════════════════════════════════════════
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
                self.day = today
                self.start_equity = equity
                self.pnl_usd = 0.0
                self.trades_today = 0
                self.wins = 0
                self.losses = 0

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
                    return True, f"Daily loss limit hit ({loss_pct*100:.1f}%)"
        return False, ""


# ══════════════════════════════════════════════════════════════════════
#  EXECUTOR
# ══════════════════════════════════════════════════════════════════════
class TradeExecutor:
    def __init__(self):
        self.client        = BitgetClient()
        self.tracker       = DailyTracker()
        self.active_trades: dict = {}   # symbol -> ActiveTrade
        self._lock         = threading.Lock()
        self._monitor_thread = None
        self._running      = False
        # Sync with actual Bitget positions on startup
        self._sync_from_bitget()
        # Start monitor
        self._running = True
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop, daemon=True, name="PositionMonitor")
        self._monitor_thread.start()

    def _sync_from_bitget(self):
        """On startup, rebuild active_trades from actual Bitget open positions."""
        if not BITGET_API_KEY:
            return
        try:
            positions = self.client.get_positions()
            for p in positions:
                sym_raw   = p.get("symbol", "")
                base      = sym_raw.replace("USDT", "")
                sym_norm  = f"{base}/USDT"
                hold_side = p.get("holdSide", "long")
                direction = "LONG" if hold_side == "long" else "SHORT"
                size      = float(p.get("total", 0))
                entry     = float(p.get("averageOpenPrice") or p.get("openPriceAvg") or 0)
                if size > 0 and sym_norm not in self.active_trades:
                    # Try to read existing TP/SL orders from Bitget
                    rec_sl, rec_tp1, rec_tp2 = 0.0, 0.0, 0.0
                    try:
                        orders = self.client._request("GET",
                            "/api/v2/mix/order/orders-plan-pending",
                            params={"symbol": p.get("symbol",""),
                                    "productType": PRODUCT_TYPE})
                        if isinstance(orders, list):
                            for o in orders:
                                ptype = o.get("planType","")
                                tprice = float(o.get("triggerPrice", 0) or 0)
                                if ptype == "loss_plan" and tprice > 0:
                                    rec_sl = tprice
                                elif ptype == "profit_plan" and tprice > 0:
                                    if rec_tp1 == 0:
                                        rec_tp1 = tprice
                                    else:
                                        rec_tp2 = tprice
                    except Exception:
                        pass
                    # Estimate TP2 from ATR if not found (1.5x SL distance from entry)
                    if rec_tp1 == 0 and rec_sl > 0 and entry > 0:
                        sl_dist = abs(entry - rec_sl)
                        if direction == "LONG":
                            rec_tp1 = round(entry + sl_dist * (TP1_MULT / SL_MULT), 8)
                            rec_tp2 = round(entry + sl_dist * (TP2_MULT / SL_MULT), 8)
                        else:
                            rec_tp1 = round(entry - sl_dist * (TP1_MULT / SL_MULT), 8)
                            rec_tp2 = round(entry - sl_dist * (TP2_MULT / SL_MULT), 8)
                    trade = ActiveTrade(
                        symbol=sym_norm, direction=direction, entry_price=entry,
                        size_total=size, sl=rec_sl, tp1=rec_tp1, tp2=rec_tp2,
                        tp3=0.0,
                        leverage=int(p.get("leverage", 10)), risk_usd=0.0,
                        score=0.0, session="RECOVERED", confidence="recovered",
                        entry_equity=self.client.get_total_equity(),
                    )
                    self.active_trades[sym_norm] = trade
                    EXECUTOR_OPEN_SYMBOLS.add(sym_norm)
                    print(f"  [SYNC] Recovered: {sym_norm} {direction} size={size}")
            if positions:
                print(f"  [SYNC] Recovered {len(positions)} position(s) from Bitget")
            else:
                print(f"  [SYNC] No open positions on Bitget — starting clean")
        except Exception as e:
            print(f"  [SYNC] Startup sync error: {e}")

    def on_signal(self, sig) -> bool:
        with self._lock:
            if len(self.active_trades) >= MAX_OPEN_POSITIONS:
                print(f"  [EX] Skipping {sig.symbol} — max {MAX_OPEN_POSITIONS} positions")
                tg(f"⏭ {sig.symbol} skipped — max positions open")
                return False
            if any(t.symbol == sig.symbol for t in self.active_trades.values()):
                print(f"  [EX] Skipping {sig.symbol} — already have position")
                return False
            equity = self._get_equity()
            self.tracker.reset_if_new_day(equity)
            halted, reason = self.tracker.is_halted()
            if halted:
                tg(f"🚨 <b>DAILY LOSS LIMIT</b>\nSkipping {sig.symbol}: {reason}")
                return False
            if not BITGET_API_KEY:
                print("  [EX] No Bitget credentials — signal only mode")
                tg(f"⚠️ No API key — {sig.symbol} signal only, no execution")
                return False
        return self._open_trade(sig)

    def _open_trade(self, sig) -> bool:
        symbol    = sig.symbol
        direction = sig.direction
        entry     = sig.entry
        sl        = sig.sl
        tp1       = sig.tp1
        tp2       = sig.tp2
        tp3       = sig.tp3
        print(f"  [EX] _open_trade called: {symbol} {direction}")
        try:
            # Sizing
            balance  = self.client.get_total_equity()
            avail    = self.client.get_balance()
            if balance < 5:
                tg(f"⚠️ Insufficient equity: ${balance:.2f}")
                return False
            if avail < 2:
                tg(f"⚠️ Insufficient available margin: ${avail:.2f}")
                return False

            score     = getattr(sig, "score", 5.5)
            regime    = getattr(sig, "regime", "RANGING")
            conv_risk = 0.01
            if regime == "VOLATILE":
                conv_risk = 0.005
            risk_usd  = balance * conv_risk

            sl_dist   = abs(entry - sl) / entry
            if sl_dist <= 0:
                return False

            max_margin   = balance * 0.03
            atr_pct      = (sig.atr / entry * 100) if sig.entry > 0 else 2.0
            leverage     = _calc_leverage(score, atr_pct)
            leverage     = min(leverage, MAX_LEVERAGE)
            max_notional = max_margin * leverage
            notional     = min(risk_usd / sl_dist, max_notional)
            notional     = max(notional, 5.5)

            sym_info       = self.client.get_symbol_info(symbol)
            price_place    = int(sym_info.get("pricePlace", 4))
            vol_place      = int(sym_info.get("volumePlace", 0))
            min_size       = float(sym_info.get("minTradeNum", 0.001))
            qty            = max(round(notional / entry, vol_place), min_size)

            print(f"  [EX] {direction} {symbol} qty={qty} notional=${qty*entry:.2f} lev={leverage}x")

            # ── Funding rate check ──────────────────────────────────
            # Skip or reduce size if funding is too expensive
            funding_rate = self.client.get_funding_rate(symbol)
            funding_cost_24h = abs(funding_rate) * 3  # 3 payments per 24h
            if funding_cost_24h > 0.003:  # >0.3% daily funding cost
                # Reduce risk by 50% if funding is expensive
                risk_usd *= 0.5
                notional  = min(risk_usd / sl_dist, max_notional)
                notional  = max(notional, 5.5)
                qty       = max(round(notional / entry, vol_place), min_size)
                print(f"  [EX] High funding ({funding_rate*100:.3f}%) — size halved")
            elif funding_cost_24h > 0.005:  # >0.5% daily — skip entirely
                tg(f"⚠️ {symbol} skipped — funding rate {funding_rate*100:.3f}% too high")
                return False

            # Step 1: Set leverage
            hold_side = "long" if direction == "LONG" else "short"
            self.client.set_margin_mode(symbol)
            self.client.set_leverage(symbol, leverage, hold_side)
            time.sleep(0.3)

            # Step 2: Entry — try limit order 0.3% better first, fall back to market
            entry_side   = "buy" if direction == "LONG" else "sell"
            # Limit price: 0.3% below market for longs (better fill), above for shorts
            limit_offset = 0.003  # 0.3%
            if direction == "LONG":
                limit_price = round(entry * (1 - limit_offset), price_place)
            else:
                limit_price = round(entry * (1 + limit_offset), price_place)

            order_id   = ""
            actual_price = None
            try:
                oid   = _client_oid("entry_lim")
                lim_order = self.client.place_limit_order(
                    symbol, entry_side, qty, limit_price, client_oid=oid)
                lim_id = lim_order.get("orderId", "") if lim_order else ""
                print(f"  [EX] Limit order placed at {limit_price} (0.3% better)")

                # Wait up to 90 seconds for fill
                for _wait in range(9):
                    time.sleep(10)
                    fill = self._get_fill_price(symbol, lim_id)
                    if fill:
                        actual_price = fill
                        order_id = lim_id
                        print(f"  [EX] Limit filled at {actual_price} ✅")
                        break
                    # Check if order still open
                    try:
                        status = self.client._request("GET",
                            "/api/v2/mix/order/detail",
                            params={"symbol": _bg_symbol(symbol),
                                    "productType": PRODUCT_TYPE,
                                    "orderId": lim_id})
                        if status.get("status") in ("cancelled", "full_fill", "filled"):
                            break
                    except Exception:
                        pass

                if not actual_price:
                    # Cancel limit and fall back to market
                    try:
                        self.client._request("POST", "/api/v2/mix/order/cancel-order",
                            body={"symbol": _bg_symbol(symbol),
                                  "productType": PRODUCT_TYPE,
                                  "orderId": lim_id})
                        print(f"  [EX] Limit not filled — falling back to market")
                    except Exception:
                        pass
                    raise Exception("limit_not_filled")

            except Exception as _lim_e:
                # Market order fallback
                if str(_lim_e) != "limit_not_filled":
                    print(f"  [EX] Limit order failed ({_lim_e}) — using market")
                oid   = _client_oid("entry")
                order = self.client.place_market_order(symbol, entry_side, qty, client_oid=oid)
                order_id = order.get("orderId", "")
                time.sleep(1.5)
                actual_price = self._get_fill_price(symbol, order_id) or entry
                print(f"  [EX] Market order filled at {actual_price}")

            # Read actual leverage from Bitget account settings (more reliable than position)
            try:
                lev_data = self.client._request(
                    "GET", "/api/v2/mix/account/account",
                    params={"symbol": _bg_symbol(symbol),
                            "productType": PRODUCT_TYPE,
                            "marginCoin": MARGIN_COIN})
                bitget_lev = int(lev_data.get("crossedMaxAvailableMargin") and
                                  lev_data.get("leverage") or
                                  lev_data.get("fixedLongLeverage") or
                                  lev_data.get("fixedShortLeverage") or leverage)
                # Simpler: just read from position after small delay
                time.sleep(0.5)
                pos_info = self.client.get_position(symbol)
                if pos_info:
                    raw_lev = (pos_info.get("leverage") or
                               pos_info.get("info", {}).get("leverage") or
                               str(leverage))
                    pos_lev = int(float(str(raw_lev)))
                    if pos_lev > 0 and pos_lev != leverage:
                        print(f"  [EX] Leverage: requested {leverage}x, "
                              f"Bitget opened at {pos_lev}x")
                        leverage = pos_lev
            except Exception as _lev_e:
                print(f"  [EX] Leverage readback error: {_lev_e}")

            # Step 3: SL — retry 3x, close if all fail
            sl_order_id = ""
            sl_placed   = False
            for _attempt in range(3):
                try:
                    sl_oid    = _client_oid("sl")
                    sl_order  = self.client.place_sl_order(symbol, qty, sl, hold_side, client_oid=sl_oid)
                    sl_order_id = sl_order.get("orderId", "") if sl_order else ""
                    if sl_order_id:
                        sl_placed = True
                        print(f"  [EX] SL placed: {sl_order_id}")
                        break
                except Exception as _e:
                    print(f"  [EX] SL attempt {_attempt+1} failed: {_e}")
                    time.sleep(0.5)
            if not sl_placed:
                try:
                    self.client.close_position(symbol, hold_side)
                except Exception:
                    pass
                tg(f"🚨 <b>TRADE CLOSED — SL could not be placed</b>\n{symbol} closed to protect capital.")
                return False

            # Step 4: Native Bitget Trailing Stop
            # Activates when price hits TP1, then trails from peak
            # Bitget manages the exit — no partial close polling needed
            tp1_order_id = ""
            tp2_order_id = ""
            try:
                sym_info_t   = self.client.get_symbol_info(symbol)
                price_place_t= int(sym_info_t.get("pricePlace", 4))
                vol_place_t  = int(sym_info_t.get("volumePlace", 2))
                atr_pct_t    = (getattr(sig, "atr", 0) / actual_price * 100) if actual_price > 0 else 2.0
                callback_pct = round(max(1.0, min(3.0, atr_pct_t * 0.6)), 1)
                trail_body = {
                    "symbol":        _bg_symbol(symbol),
                    "productType":   PRODUCT_TYPE,
                    "marginCoin":    MARGIN_COIN,
                    "planType":      "moving_plan",
                    "triggerPrice":  f"{tp1:.{price_place_t}f}",
                    "triggerType":   "mark_price",
                    "callbackRatio": f"{callback_pct/100:.4f}",
                    "holdSide":      hold_side,
                    "size":          f"{qty:.{vol_place_t}f}",
                }
                self.client._request("POST", "/api/v2/mix/order/place-tpsl-order",
                                     body=trail_body)
                print(f"  [EX] ✅ Trailing stop: activates @ {_fp(tp1)}, "
                      f"callback {callback_pct}%")
            except Exception as _te:
                print(f"  [EX] Trailing stop failed: {_te} — SL only protection")

            # Record trade
            trade = ActiveTrade(
                symbol=symbol, direction=direction, entry_price=actual_price,
                size_total=qty, sl=sl, tp1=tp1, tp2=tp2, tp3=tp3,
                leverage=leverage, risk_usd=risk_usd, score=score,
                session=getattr(sig, "session", ""),
                confidence=getattr(sig, "confidence", ""),
                sl_order_id=sl_order_id, tp2_order_id=tp2_order_id,
                entry_equity=self.client.get_total_equity(),
            )
            with self._lock:
                self.active_trades[symbol] = trade
                EXECUTOR_OPEN_SYMBOLS.add(symbol)

            tg(self._fmt_open(trade, balance, qty * actual_price))
            print(f"  [EX] Trade opened ✅")
            return True

        except Exception as e:
            print(f"  [EX] Open trade error: {e}")
            tg(f"⚠️ <b>Trade execution error</b>\n{symbol} {direction}\n{str(e)[:200]}")
            return False

    def _monitor_loop(self):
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
        try:
            pos = self.client.get_position(trade.symbol)

            # Position gone — closed by exchange (SL, trailing stop, or TP)
            pos_size = float(pos.get("total", 0)) if pos else 0
            try:
                sym_info  = self.client.get_symbol_info(trade.symbol)
                min_sz    = float(sym_info.get("minTradeNum", 0.001))
            except Exception:
                min_sz    = 0.001
            if pos is None or pos_size < min_sz:
                self._handle_close(trade)
                return

            current_price = float(pos.get("markPrice") or
                                  pos.get("info", {}).get("markPrice") or 0)

            # Notify when trailing stop activates (price crossed TP1)
            if not trade.tp1_hit and current_price > 0 and trade.tp1 > 0:
                tp1_crossed = (trade.direction == "LONG"  and current_price >= trade.tp1) or \
                              (trade.direction == "SHORT" and current_price <= trade.tp1)
                if tp1_crossed:
                    trade.tp1_hit = True
                    pnl_est = self._calc_partial_pnl(trade, current_price, trade.size_total)
                    sign = "+" if pnl_est >= 0 else ""
                    tg(f"✅ <b>TP1 CROSSED — {trade.symbol}</b>\n"
                       f"Price {_fp(current_price)} reached TP1 {_fp(trade.tp1)}\n"
                       f"🎯 Trailing stop now active — Bitget trailing from peak\n"
                       f"Unrealised: ${sign}{pnl_est:.2f}\n"
                       f"<i>{_now()}</i>")
                    print(f"  [EX] TP1 crossed — trailing stop now active on {trade.symbol}")

            # 48h timeout — force close
            if (time.time() - trade.open_time) / 3600 >= 48:
                self._handle_timeout(trade)

        except Exception as e:
            print(f"  [CHECK] {trade.symbol}: {e}")

    def _move_sl(self, trade: ActiveTrade, new_sl_price: float, reason: str):
        """Cancel existing SL and place new one at new_sl_price."""
        try:
            self.client.cancel_tpsl_orders(trade.symbol)
            time.sleep(0.3)
            remaining = self.client.get_position(trade.symbol)
            rem_size  = float(remaining.get("contracts", trade.size_total) or trade.size_total) if remaining else trade.size_total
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
        """TP1 hit: close 25% via market order, move SL to break-even."""
        print(f"  [EX] TP1 hit on {trade.symbol}")
        trade.tp1_hit = True
        current_price = self.client.get_price(trade.symbol)

        # Actually close 25% on exchange via market order
        close_side = "sell" if trade.direction == "LONG" else "buy"
        try:
            sym_info  = self.client.get_symbol_info(trade.symbol)
            vol_place = int(sym_info.get("volumePlace", 2))
            close_qty = round(trade.size_tp1, vol_place)
            min_size  = float(sym_info.get("minTradeNum", 0.001))
            if close_qty >= min_size:
                self.client.place_market_order(
                    trade.symbol, close_side, close_qty,
                    reduce_only=True, client_oid=_client_oid("tp1_close"))
                print(f"  [EX] TP1 closed {close_qty} {trade.symbol} at market")
            else:
                print(f"  [EX] TP1 qty {close_qty} below min {min_size} — skipping partial")
        except Exception as e:
            print(f"  [EX] TP1 close error: {e}")

        partial_pnl = self._calc_partial_pnl(trade, current_price, trade.size_tp1)
        trade.realised_pnl += partial_pnl

        # Move SL to break-even
        self._move_sl(trade, trade.entry_price, "TP1 hit → break-even")

        sign = "+" if partial_pnl >= 0 else ""
        tg(f"✅ <b>TP1 HIT — {trade.symbol}</b>\n"
           f"Closed 25% @ {_fp(current_price)}\n"
           f"Partial: ${sign}{partial_pnl:.2f}\n"
           f"SL → break-even {_fp(trade.entry_price)}\n"
           f"<i>{_now()}</i>")

    def _handle_tp2(self, trade: ActiveTrade, pos: dict):
        """TP2 hit: close 35% via market order, activate trailing stop on runner."""
        print(f"  [EX] TP2 hit on {trade.symbol}")
        trade.tp2_hit = True
        current_price = self.client.get_price(trade.symbol)

        # Actually close 35% on exchange via market order
        close_side = "sell" if trade.direction == "LONG" else "buy"
        try:
            sym_info  = self.client.get_symbol_info(trade.symbol)
            vol_place = int(sym_info.get("volumePlace", 2))
            close_qty = round(trade.size_tp2, vol_place)
            min_size  = float(sym_info.get("minTradeNum", 0.001))
            if close_qty >= min_size:
                self.client.place_market_order(
                    trade.symbol, close_side, close_qty,
                    reduce_only=True, client_oid=_client_oid("tp2_close"))
                print(f"  [EX] TP2 closed {close_qty} {trade.symbol} at market")
        except Exception as e:
            print(f"  [EX] TP2 close error: {e}")

        partial_pnl   = self._calc_partial_pnl(trade, current_price, trade.size_tp2)
        trade.realised_pnl += partial_pnl

        # Cancel fixed SL and place native trailing stop
        # Callback % scaled to volatility: high ATR → wider trail
        try:
            atr_pct = abs(trade.tp1 - trade.entry_price) / trade.entry_price * 100 / TP1_MULT if TP1_MULT > 0 else 1.5
            callback_pct = max(1.0, min(3.0, atr_pct * 0.8))  # 1–3% range
            self.client.cancel_tpsl_orders(trade.symbol)
            time.sleep(0.4)
            self._place_trailing_stop(trade, current_price, callback_pct=round(callback_pct, 1))
        except Exception as e:
            print(f"  [EX] Trailing stop failed ({e}) — falling back to fixed SL at TP1")
            self._move_sl(trade, trade.tp1, "TP2 fallback → SL to TP1")

        tg(self._fmt_tp2(trade, current_price, partial_pnl))

    def _place_trailing_stop(self, trade: ActiveTrade, current_price: float,
                              callback_pct: float = 1.5):
        """
        Place a native Bitget trailing stop using planType=moving_plan.
        callback_pct: how far price must pull back from peak to trigger (e.g. 1.5 = 1.5%)
        The stop follows price automatically on Bitget's servers — no polling needed.
        """
        sym      = _bg_symbol(trade.symbol)
        hold_side = "buy" if trade.direction == "LONG" else "sell"

        # Get remaining position size
        try:
            pos      = self.client.get_position(trade.symbol)
            rem_size = float(pos.get("contracts") or pos.get("total") or trade.size_total)
        except Exception:
            rem_size = trade.size_total * 0.4  # estimate runner size

        # Format size
        try:
            sym_info  = self.client.get_symbol_info(trade.symbol)
            vol_place = int(sym_info.get("volumePlace", 2))
            size_str  = f"{rem_size:.{vol_place}f}"
        except Exception:
            size_str  = str(round(rem_size, 2))

        body = {
            "symbol":        sym,
            "productType":   PRODUCT_TYPE,
            "marginCoin":    MARGIN_COIN,
            "planType":      "moving_plan",
            "triggerPrice":  _fmt_price(current_price),
            "triggerType":   "mark_price",
            "callbackRatio": f"{callback_pct / 100:.4f}",  # 1.5% → "0.0150"
            "holdSide":      hold_side,
            "size":          size_str,
        }
        print(f"  [EX] Placing trailing stop: {callback_pct}% callback on {sym} size={size_str}")
        result = self.client._request("POST",
                                      "/api/v2/mix/order/place-tpsl-order",
                                      body=body)
        print(f"  [EX] Trailing stop placed ✅")
        tg(f"🎯 <b>Trailing stop active — {trade.symbol}</b>\n"
           f"Callback: <b>{callback_pct}%</b> from peak\n"
           f"Follows price automatically on Bitget")


    def _handle_close(self, trade: ActiveTrade):
        print(f"  [EX] Position closed: {trade.symbol}")
        equity_now = self.client.get_total_equity()
        total_pnl  = equity_now - trade.entry_equity
        self.tracker.record(total_pnl)

        # Determine outcome for ML recording
        hold_hours = (time.time() - trade.open_time) / 3600
        risk_usd   = trade.risk_usd if trade.risk_usd > 0 else 1
        r_multiple = total_pnl / risk_usd if risk_usd else 0
        if r_multiple > 2.0:     outcome = "WIN_TP3"
        elif r_multiple > 0.5:   outcome = "WIN_TP2"
        elif r_multiple > 0:     outcome = "WIN_TP1"
        elif hold_hours >= 47:   outcome = "TIMEOUT"
        else:                    outcome = "LOSS"

        # Record to ML data store
        try:
            from ml_data_store import update_outcome_by_symbol
            update_outcome_by_symbol(
                trade.symbol, trade.direction,
                outcome, r_multiple, hold_hours,
                exit_price=equity_now  # proxy
            )
            print(f"  [ML] Outcome recorded: {trade.symbol} {outcome} {r_multiple:.2f}R")
        except Exception as _ml_e:
            print(f"  [ML] Outcome record error: {_ml_e}")

        tg(self._fmt_close(trade, equity_now, total_pnl))
        with self._lock:
            self.active_trades.pop(trade.symbol, None)
            EXECUTOR_OPEN_SYMBOLS.discard(trade.symbol)

    def _handle_timeout(self, trade: ActiveTrade):
        print(f"  [EX] 48h timeout on {trade.symbol}")
        self.client.cancel_tpsl_orders(trade.symbol)
        time.sleep(0.5)
        self.client.close_position(trade.symbol, trade.hold_side)
        tg(f"⏰ <b>48h TIMEOUT</b> — {trade.symbol}\nPosition closed at market.")
        time.sleep(2)
        self._handle_close(trade)

    def _get_equity(self) -> float:
        try:
            return self.client.get_total_equity()
        except Exception:
            return 0.0

    def _get_fill_price(self, symbol: str, order_id: str) -> Optional[float]:
        try:
            fills = self.client.get_order_fills(symbol, order_id)
            if fills:
                prices = [float(f.get("price", 0)) for f in fills]
                return sum(prices) / len(prices)
        except Exception:
            pass
        return None

    def _calc_partial_pnl(self, trade: ActiveTrade, exit_price: float, qty: float) -> float:
        # Futures P&L = price_diff * qty (qty already in base units, P&L in USDT)
        # leverage is baked into qty via notional sizing so don't multiply again
        notional = qty * trade.entry_price  # USDT value of the position
        pct_move  = (exit_price - trade.entry_price) / trade.entry_price
        if trade.direction == "SHORT":
            pct_move = -pct_move
        return round(notional * pct_move, 4)

    def _fmt_open(self, t: ActiveTrade, balance: float, notional: float) -> str:
        sl_pct  = abs(t.entry_price - t.sl) / t.entry_price * 100
        tp2_pct = abs(t.tp2 - t.entry_price) / t.entry_price * 100
        rr      = tp2_pct / sl_pct if sl_pct > 0 else 0
        emoji   = "📈" if t.direction == "LONG" else "📉"
        atr_pct_t    = abs(t.tp1 - t.entry_price) / t.entry_price * 100 if t.entry_price > 0 else 2.0
        callback_pct = round(max(1.0, min(3.0, atr_pct_t * 0.6)), 1)
        return (
            f"{emoji} <b>TRADE OPENED — {t.symbol}</b>\n"
            f"{t.confidence} · Score {t.score:.1f} · {t.session}\n\n"
            f"<b>Entry</b>     {_fp(t.entry_price)}\n"
            f"<b>Direction</b> {t.direction} · <b>{t.leverage}x</b>\n"
            f"<b>Notional</b>  ~${notional:.2f}\n"
            f"<b>Risk</b>      ${t.risk_usd:.2f}\n\n"
            f"🛑 <b>SL</b>   {_fp(t.sl)}  ({sl_pct:.2f}%)\n"
            f"🎯 <b>Trail</b> activates @ {_fp(t.tp1)} → trails {callback_pct}% from peak\n"
            f"💰 <b>TP2</b>  {_fp(t.tp2)}  (+{tp2_pct:.1f}%)  R/R {rr:.1f}x\n\n"
            f"<b>Wallet:</b> ${balance:.2f}  |  <i>{_now()}</i>"
        )

    def _fmt_tp2(self, t: ActiveTrade, price: float, pnl: float) -> str:
        sign = "+" if pnl >= 0 else ""
        return (
            f"💰 <b>TP2 HIT — {t.symbol}</b>\n\n"
            f"Partial: ${sign}{pnl:.2f}\n"
            f"Realised: ${t.realised_pnl:+.2f}\n\n"
            f"🏃 Runner active — SL locked at TP1 ({_fp(t.tp1)})\n"
            f"<i>{_now()}</i>"
        )

    def _fmt_close(self, t: ActiveTrade, equity: float, total_pnl: float) -> str:
        sign    = "+" if total_pnl >= 0 else ""
        emoji   = "🏆" if total_pnl > 0 else "🛑"
        outcome = "WIN" if total_pnl > 0 else "LOSS"
        hold_h  = (time.time() - t.open_time) / 3600
        pnl_pct = total_pnl / t.entry_equity * 100 if t.entry_equity > 0 else 0
        return (
            f"{emoji} <b>TRADE CLOSED — {outcome}</b>\n"
            f"{t.symbol} {t.direction}\n\n"
            f"Entry:  {_fp(t.entry_price)}\n"
            f"P&L:    <b>${sign}{total_pnl:.2f} ({sign}{pnl_pct:.2f}%)</b>\n"
            f"Hold:   {hold_h:.1f}h\n\n"
            f"<b>💼 Wallet: ${equity:.2f}</b>\n"
            f"Today:  {self.tracker.wins}W / {self.tracker.losses}L  "
            f"${self.tracker.pnl_usd:+.2f}\n"
            f"<i>{_now()}</i>"
        )


# ══════════════════════════════════════════════════════════════════════
#  SIGNAL TIERS
# ══════════════════════════════════════════════════════════════════════
_TIERS = [
    (8.5, 20, 15, 10),
    (7.0, 15, 12,  8),
    (5.5, 12,  8,  5),
    (2.5,  8,  5,  3),
]

def _calc_leverage(score: float, atr_pct: float) -> int:
    if   score >= 8.5: base_lev = 15
    elif score >= 7.0: base_lev = 12
    elif score >= 5.5: base_lev =  8
    else:              base_lev =  5
    if   atr_pct >= 5.0: base_lev = max(3,  base_lev - 5)
    elif atr_pct >= 3.0: base_lev = max(5,  base_lev - 3)
    elif atr_pct < 1.0:  base_lev = min(base_lev + 2, MAX_LEVERAGE)
    return min(base_lev, MAX_LEVERAGE)


# ══════════════════════════════════════════════════════════════════════
#  SINGLETON
# ══════════════════════════════════════════════════════════════════════
EXECUTOR_OPEN_SYMBOLS: set = set()
executor = TradeExecutor()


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
            print(f"  Balance: ${bal:.4f} USDT")
            print(f"  Equity:  ${eq:.4f} USDT")
            print(f"  Open positions: {len(pos)}")
            print("  Connection OK ✅")
        except Exception as e:
            print(f"  Connection FAILED: {e}")
