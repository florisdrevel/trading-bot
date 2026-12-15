"""
╔══════════════════════════════════════════════════════════════════════════╗
║     BITGET FUTURES EXECUTION ENGINE  v1.1                            ║
║     Autonomous trade execution · Full position lifecycle mgmt        ║
║     Entry · SL · TP1/TP2/TP3 · Break-even · Telegram updates        ║
╚══════════════════════════════════════════════════════════════════════════╝

v1.1 changes:
 - on_signal(): 3-layer Bitget position check before any trade
     Block 1: max position count
     Block 2: same symbol already open in any direction
     Block 3: account already has opposite direction — no simultaneous long+short
 - _open_trade(): removed 2-min pullback wait loop
     Replaced with limit order 0.1% inside price + 30s fill timeout
     If not filled in 30s → cancel and skip (signal expired cleanly)
 - Fail-closed: if Bitget position check throws, block the trade
"""

import os, time, hmac, hashlib, base64, json, threading, requests
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Optional
from dotenv import load_dotenv, find_dotenv

load_dotenv(find_dotenv(), override=True)

@dataclass
class Signal:
    """Trade signal passed to TradeExecutor.on_signal()"""
    symbol:    str
    direction: str      # "LONG" or "SHORT"
    entry:     float
    sl:        float
    tp1:       float
    tp2:       float
    tp3:       float
    atr:       float    = 0.0
    score:     float    = 7.0
    rr:        float    = 2.0
    regime:    str      = "TRENDING"
    reasons:   list     = None
    signal_id: int      = 0     # scanner DB row id (set after execution)
    stop_mult: float    = 0.0   # TREND: initial stop = stop_mult × ATR from the fill
    trail_mult: float   = 0.0   # TREND: chandelier trail = trail_mult × ATR behind the peak

    def __post_init__(self):
        if self.reasons is None:
            self.reasons = []


@dataclass
class AccountConfig:
    """One Bitget account + its paired Telegram destination."""
    label:             str
    bitget_api_key:    str
    bitget_secret_key: str
    bitget_passphrase: str
    telegram_token:    str
    telegram_chat_id:  str


def load_account_configs() -> list:
    """
    One AccountConfig per configured Bitget account, each wired to its own
    Telegram chat — account N via BITGET_API_KEY_N / BITGET_SECRET_KEY_N /
    BITGET_PASSPHRASE_N / TELEGRAM_TOKEN_N / TELEGRAM_CHAT_ID_N / ACCOUNT_LABEL_N.
    Account 1 falls back to the legacy unsuffixed env vars if _1 isn't set,
    so an existing single-account deployment needs zero env var changes.
    Stops at the first index with no API key configured.
    """
    configs = []
    n = 1
    while True:
        suffix  = f"_{n}"
        api_key = os.getenv(f"BITGET_API_KEY{suffix}")
        if not api_key and n == 1:
            api_key = os.getenv("BITGET_API_KEY", "")
            secret     = os.getenv("BITGET_SECRET_KEY", "")
            passphrase = os.getenv("BITGET_PASSPHRASE", "")
            tg_token   = os.getenv("TELEGRAM_TOKEN", "")
            tg_chat    = os.getenv("TELEGRAM_CHAT_ID", "")
            label      = os.getenv("ACCOUNT_LABEL_1", "Account 1")
        else:
            secret     = os.getenv(f"BITGET_SECRET_KEY{suffix}", "")
            passphrase = os.getenv(f"BITGET_PASSPHRASE{suffix}", "")
            tg_token   = os.getenv(f"TELEGRAM_TOKEN{suffix}", "")
            tg_chat    = os.getenv(f"TELEGRAM_CHAT_ID{suffix}", "")
            label      = os.getenv(f"ACCOUNT_LABEL{suffix}", f"Account {n}")
        if not api_key:
            break
        configs.append(AccountConfig(label, api_key, secret, passphrase, tg_token, tg_chat))
        n += 1
    return configs

# ══════════════════════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════════════════════
# Bot identity — mirrors scanner
_BOT_MODE = os.getenv("BOT_MODE", "LONG")
_BOT_ICON = "🤖🚀" if _BOT_MODE == "LONG" else "🤖☄️"
_BOT_NAME = f"{_BOT_ICON} Long-Bot" if _BOT_MODE == "LONG" else f"{_BOT_ICON} Short-Bot"

BITGET_BASE        = "https://api.bitget.com"
PRODUCT_TYPE       = "USDT-FUTURES"
MARGIN_COIN        = "USDT"
MARGIN_MODE        = "crossed"

# Risk config
RISK_PCT           = 0.01             # 1% account per trade
MAX_OPEN_POSITIONS = int(os.getenv("MAX_OPEN_POSITIONS", "8"))   # whole account

# TREND strategy (4h breakout, chandelier trail — see orderflow_scanner.py).
# Backtest 2024-2026, 20 coins, 8 positions: 0.75% risk → ~23%/yr, max DD ~26%;
# 1.0% → ~28%/yr, max DD ~33%. Raise TREND_RISK_PCT only with eyes open.
TREND_RISK_PCT         = float(os.getenv("TREND_RISK_PCT", "0.005"))
TREND_MAX_POSITIONS    = int(os.getenv("TREND_MAX_POSITIONS", "12"))  # whole account, TREND entries
TREND_LEVERAGE         = int(os.getenv("TREND_LEVERAGE", "5"))
TREND_MAX_NOTIONAL_PCT = float(os.getenv("TREND_MAX_NOTIONAL_PCT", "0.6"))  # per trade, of equity
TREND_MAX_HOLD_H       = float(os.getenv("TREND_MAX_HOLD_H", "720"))       # 30 days
TREND_TRAIL_STEP_PCT   = 0.003   # min SL improvement before re-placing (trail is wide)

_DATA_DIR = os.getenv("DATA_DIR", "/app/data" if os.path.isdir("/app/data") else "/tmp")

def _managed_directions() -> set:
    """Directions this process manages: its BOT_MODE plus the TREND directions
    it trades (TREND_DIRECTIONS=LONG|SHORT|BOTH, default = BOT_MODE)."""
    mode = os.getenv("BOT_MODE", "LONG").upper()
    td   = os.getenv("TREND_DIRECTIONS", mode).upper()
    dirs = {mode}
    dirs |= {"LONG", "SHORT"} if td == "BOTH" else {td}
    return dirs
DAILY_LOSS_LIMIT   = 0.05             # 5% daily loss → halt
MAX_LEVERAGE       = 10   # hard cap — reversal strategy, not momentum

# TP/SL multipliers
SL_MULT            = 1.5
TP1_MULT           = 1.5   # TP1 at 1.5x SL distance — raised from 1.0 (was 1:1, now 1.5:1)
TP2_MULT           = 3.5
TP3_MULT           = 5.0
TP1_CLOSE_PCT      = 0.50   # close 50% at fixed TP1 (+1.6%)
TP2_CLOSE_PCT      = 0.50   # runner: remaining 50% on trailing stop
TP3_CLOSE_PCT      = 0.40

# Software trailing stop (runner, post-TP1). Bitget's moving_plan trailing
# orders were unreliable, so the bot manages the trail itself: every monitor
# cycle it tracks the best favourable price and ratchets the SL order up
# (LONG) / down (SHORT) once the improvement clears SW_TRAIL_MIN_STEP_PCT.
SW_TRAIL_MIN_STEP_PCT = 0.0015   # 0.15% minimum improvement before re-placing SL
# Trail callback = the trade's own initial risk (1R), clamped to these bounds.
# Previously it was 0.6x the TP1 distance clamped to 1-3%, which on 0.8% stops
# trailed further behind the peak than the whole initial risk.
TRAIL_MIN_PCT      = 0.5
TRAIL_MAX_PCT      = 3.0
TAKER_FEE          = 0.0006   # per side; fallback only when Bitget's realised figures are unavailable

MONITOR_INTERVAL   = 10
ORDER_TIMEOUT      = 30
MAX_RETRIES        = 3


# ══════════════════════════════════════════════════════════════════════
#  TELEGRAM
# ══════════════════════════════════════════════════════════════════════
def _send_telegram(token: str, chat_id: str, label: str, msg: str, silent: bool = False):
    """Send a Telegram message via a specific bot token/chat — never crashes the caller."""
    if not token or not chat_id:
        print(f"[TG:{label}] {msg}")
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": msg,
                  "parse_mode": "HTML", "disable_notification": silent},
            timeout=10
        )
    except Exception as e:
        print(f"TG error [{label}]: {e}")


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
    def __init__(self, api_key: str, secret_key: str, passphrase: str):
        self.key        = api_key
        self.secret     = secret_key
        self.passphrase = passphrase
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

    def cancel_order(self, symbol: str, order_id: str) -> bool:
        try:
            self._request("POST", "/api/v2/mix/order/cancel-order",
                          body={"symbol": _bg_symbol(symbol),
                                "productType": PRODUCT_TYPE,
                                "orderId": order_id})
            return True
        except Exception as e:
            print(f"  cancel_order error: {e}")
            return False

    def place_sl_order(self, symbol: str, size: float, trigger_price: float,
                       hold_side: str, client_oid: str = None) -> dict:
        hs = "buy" if hold_side == "long" else "sell"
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

    def get_position_history(self, symbol: str, start_ms: int) -> list:
        """Closed-position records (realised pnl, fees, close price) since start_ms."""
        data = self._request("GET", "/api/v2/mix/position/history-position",
                             params={"productType": PRODUCT_TYPE,
                                     "symbol": _bg_symbol(symbol),
                                     "startTime": str(int(start_ms)),
                                     "limit": "20"})
        if isinstance(data, dict):
            return data.get("list", []) or []
        return data if isinstance(data, list) else []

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
    realised_pnl:float = 0.0
    entry_equity:float = 0.0
    peak_profit_pct: float = 0.0   # pre-TP1 software trailing: max favourable excursion seen
    sw_trail_locked: bool  = False  # True once pre-TP1 SW trail has moved SL to break-even
    peak_price:      float = 0.0   # post-TP1 runner: best favourable price seen
    trail_callback_pct: float = 0.0  # post-TP1 runner: software trail callback %
    tp1_full_close:  bool  = False  # True when position was too small to split —
                                     # a single TP order at tp2 closes 100%
    signal_id:       int   = 0      # scanner DB row id, for outcome labelling
    regime:          str   = ""     # "TREND" for the breakout strategy
    trend_atr:       float = 0.0    # TREND: current 4h ATR (refreshed by the scanner)
    trend_mult:      float = 0.0    # TREND: chandelier multiple

    @property
    def hold_side(self) -> str:
        return "long" if self.direction == "LONG" else "short"

    @property
    def size_tp1(self) -> float:
        return round(self.size_total * TP1_CLOSE_PCT, 6)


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
            else:        self.losses += 1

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
    def __init__(self, account: AccountConfig):
        self.label            = account.label
        self.telegram_token   = account.telegram_token
        self.telegram_chat_id = account.telegram_chat_id
        self.client          = BitgetClient(account.bitget_api_key,
                                             account.bitget_secret_key,
                                             account.bitget_passphrase)
        self.tracker         = DailyTracker()
        self.close_callbacks: list = []  # fn(trade, result) — called on every close
        self.active_trades: dict = {}   # symbol -> ActiveTrade
        self.open_symbols: set   = set()
        self._lock           = threading.Lock()
        self._monitor_thread = None
        self._running        = False
        self._sync_from_bitget()
        self._running        = True
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop, daemon=True, name=f"PositionMonitor-{self.label}")
        self._monitor_thread.start()

    def tg(self, msg: str, silent: bool = False):
        _send_telegram(self.telegram_token, self.telegram_chat_id, self.label, msg, silent)

    # ── per-trade state that must survive restarts (regime, trail, DB link) ──
    def _state_path(self, symbol: str, direction: str) -> str:
        safe = "".join(ch if ch.isalnum() else "_" for ch in self.label)
        return os.path.join(_DATA_DIR, f"trade_{safe}_{_bg_symbol(symbol)}_{direction}.json")

    def _persist(self, t: "ActiveTrade"):
        try:
            with open(self._state_path(t.symbol, t.direction), "w") as f:
                json.dump({"regime": t.regime, "trend_atr": t.trend_atr,
                           "trend_mult": t.trend_mult, "signal_id": t.signal_id,
                           "peak_price": t.peak_price, "sl": t.sl,
                           "risk_usd": t.risk_usd, "open_time": t.open_time}, f)
        except Exception as e:
            print(f"  [EX] persist error: {e}")

    def _load_state(self, symbol: str, direction: str) -> dict:
        try:
            with open(self._state_path(symbol, direction)) as f:
                return json.load(f)
        except Exception:
            return {}

    def _drop_state(self, t: "ActiveTrade"):
        try:
            os.remove(self._state_path(t.symbol, t.direction))
        except Exception:
            pass

    def _sync_from_bitget(self):
        """On startup, rebuild active_trades from actual Bitget open positions.
        Only recovers positions that match this bot's direction (LONG or SHORT).
        Both bots share one account — without this filter the LONG bot would
        adopt the SHORT bot's positions and close them erroneously.
        """
        if not self.client.key:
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

                # Only recover positions that belong to THIS bot's direction.
                # The other bot manages its own positions independently.
                if direction not in _managed_directions():
                    print(f"  [SYNC] Skipping {sym_norm} {direction} "
                          f"— belongs to {direction} bot, not {_BOT_MODE} bot")
                    continue

                if size > 0 and sym_norm not in self.active_trades:
                    rec_sl, rec_tp1, rec_tp2 = 0.0, 0.0, 0.0
                    try:
                        orders = self.client._request("GET",
                            "/api/v2/mix/order/orders-plan-pending",
                            params={"symbol": p.get("symbol", ""),
                                    "productType": PRODUCT_TYPE})
                        if isinstance(orders, list):
                            for o in orders:
                                ptype  = o.get("planType", "")
                                tprice = float(o.get("triggerPrice", 0) or 0)
                                if ptype == "loss_plan" and tprice > 0:
                                    rec_sl = tprice
                                elif ptype == "profit_plan" and tprice > 0:
                                    if rec_tp1 == 0: rec_tp1 = tprice
                                    else:            rec_tp2 = tprice
                    except Exception:
                        pass
                    if rec_tp1 == 0 and rec_sl > 0 and entry > 0:
                        sl_dist = abs(entry - rec_sl)
                        if direction == "LONG":
                            rec_tp1 = round(entry + sl_dist * (TP1_MULT / SL_MULT), 8)
                            rec_tp2 = round(entry + sl_dist * (TP2_MULT / SL_MULT), 8)
                        else:
                            rec_tp1 = round(entry - sl_dist * (TP1_MULT / SL_MULT), 8)
                            rec_tp2 = round(entry - sl_dist * (TP2_MULT / SL_MULT), 8)
                    # Recovered trades used to get trail_callback_pct=0, which
                    # armed the pre-TP1 trail on the first profitable tick and
                    # moved the SL to the current price — closing the position
                    # right after every restart/redeploy. Use the same 1R rule
                    # as new trades (no trail if the SL couldn't be recovered).
                    rec_trail = 0.0
                    if rec_sl > 0 and entry > 0:
                        rec_trail = round(max(TRAIL_MIN_PCT, min(TRAIL_MAX_PCT,
                                          abs(entry - rec_sl) / entry * 100)), 2)
                    st = self._load_state(sym_norm, direction)
                    is_trend = st.get("regime") == "TREND"
                    trade = ActiveTrade(
                        symbol=sym_norm, direction=direction, entry_price=entry,
                        size_total=size, sl=rec_sl or st.get("sl", 0.0),
                        tp1=0.0 if is_trend else rec_tp1,
                        tp2=0.0 if is_trend else rec_tp2, tp3=0.0,
                        leverage=int(p.get("leverage", 10)),
                        risk_usd=st.get("risk_usd", 0.0),
                        score=0.0, session="RECOVERED", confidence="recovered",
                        entry_equity=self.client.get_total_equity(),
                        trail_callback_pct=0.0 if is_trend else rec_trail,
                        signal_id=int(st.get("signal_id", 0) or 0),
                        regime=st.get("regime", ""),
                        trend_atr=float(st.get("trend_atr", 0.0) or 0.0),
                        trend_mult=float(st.get("trend_mult", 0.0) or 0.0),
                        peak_price=float(st.get("peak_price", 0.0) or 0.0),
                    )
                    if st.get("open_time"):
                        trade.open_time = float(st["open_time"])
                        trade.session   = "RESTORED"
                    self.active_trades[sym_norm] = trade
                    self.open_symbols.add(sym_norm)
                    print(f"  [SYNC] Recovered: {sym_norm} {direction} size={size}")
            if positions:
                print(f"  [SYNC] Recovered {len(positions)} position(s) from Bitget")
            else:
                print(f"  [SYNC] No open positions on Bitget — starting clean")
        except Exception as e:
            print(f"  [SYNC] Startup sync error: {e}")

    def on_signal(self, sig) -> bool:
        # ── Hard gate: query Bitget directly — definitive source of truth ──
        # Both bots share one account. We check ALL open positions before
        # allowing any new trade. Fails closed: if check throws, block.
        try:
            actual_positions = self.client.get_positions()
            actual_count     = len(actual_positions)

            # Block 1: max position count (TREND has its own, larger cap: many
            # small positions diversify better than a few large ones)
            cap = (TREND_MAX_POSITIONS if getattr(sig, "regime", "") == "TREND"
                   else MAX_OPEN_POSITIONS)
            if actual_count >= cap:
                print(f"  [EX] Skipping {sig.symbol} — Bitget shows {actual_count} positions open")
                return False

            # Block 2: same symbol already open in ANY direction
            sig_sym = _bg_symbol(sig.symbol)
            for p in actual_positions:
                p_sym = p.get("symbol", "").upper()
                if p_sym == sig_sym:
                    p_side = p.get("holdSide", "")
                    print(f"  [EX] Skipping {sig.symbol} — {p_side} position already open on Bitget")
                    return False

            # Block 3: no simultaneous LONG + SHORT anywhere on the account
            # If any position exists in the opposite direction, block this signal.
            open_sides = {p.get("holdSide", "").lower() for p in actual_positions}
            sig_side   = "long" if sig.direction == "LONG" else "short"
            opposite   = "short" if sig_side == "long" else "long"
            if opposite in open_sides and getattr(sig, "regime", "") != "TREND":
                print(f"  [EX] Skipping {sig.symbol} {sig.direction} — "
                      f"account already has {opposite.upper()} position(s). "
                      f"No simultaneous LONG+SHORT allowed.")
                return False

        except Exception as e:
            print(f"  [EX] Bitget position check failed: {e} — blocking trade as precaution")
            return False  # fail closed

        with self._lock:
            if len(self.active_trades) >= cap:
                print(f"  [EX] Skipping {sig.symbol} — max {cap} positions")
                return False
            if any(t.symbol == sig.symbol for t in self.active_trades.values()):
                print(f"  [EX] Skipping {sig.symbol} — already have position (local cache)")
                return False
            equity = self._get_equity()
            self.tracker.reset_if_new_day(equity)
            halted, reason = self.tracker.is_halted()
            if halted:
                self.tg(f"🚨 <b>DAILY LOSS LIMIT</b>\nSkipping {sig.symbol}: {reason}")
                return False
            if not self.client.key:
                print("  [EX] No Bitget credentials — signal only mode")
                self.tg(f"⚠️ No API key — {sig.symbol} signal only, no execution")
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
            balance = self.client.get_total_equity()
            avail   = self.client.get_balance()
            if balance < 5:
                self.tg(f"⚠️ Insufficient equity: ${balance:.2f}")
                return False
            if avail < 2:
                self.tg(f"⚠️ Insufficient available margin: ${avail:.2f}")
                return False

            score  = getattr(sig, "score", 5.5)
            regime = getattr(sig, "regime", "REVERSAL")
            if regime == "TREND":
                return self._open_trend_trade(sig, balance, avail)

            # ── Score-based position sizing ───────────────────────
            # Base risk is 1% of account. Score scales it up or down.
            # This concentrates capital on the highest-conviction setups
            # and reduces exposure on marginal ones.
            #
            # Score  Multiplier  Effective risk
            #  9–10    2.0x        2.0% of account  (liq cascade + extreme RSI)
            #  8–9     1.5x        1.5% of account  (strong multi-factor setup)
            #  7–8     1.25x       1.25% of account (solid setup)
            #  6–7     1.0x        1.0% of account  (baseline)
            #  5–6     0.75x       0.75% of account (marginal — passed all gates but barely)
            #  <5      0.5x        0.5% of account  (should rarely occur)
            #
            # Hard cap: never risk more than 2% on a single trade regardless of score.
            # Hard floor: never risk less than 0.5% (keeps trades meaningful).
            if   score >= 9.0: risk_mult = 2.00
            elif score >= 8.0: risk_mult = 1.50
            elif score >= 7.0: risk_mult = 1.25
            elif score >= 6.0: risk_mult = 1.00
            elif score >= 5.0: risk_mult = 0.75
            else:              risk_mult = 0.50

            # Volatile regime halves size regardless of score
            if regime == "VOLATILE":
                risk_mult *= 0.5

            base_risk = 0.01  # 1% base
            conv_risk = max(0.005, min(0.02, base_risk * risk_mult))
            risk_usd  = balance * conv_risk
            print(f"  [EX] Score {score:.1f} → {risk_mult}x risk = "
                  f"${risk_usd:.2f} ({conv_risk*100:.2f}% of ${balance:.2f})")

            sl_dist = abs(entry - sl) / entry
            if sl_dist <= 0:
                return False

            max_margin   = balance * 0.03
            atr_pct      = (sig.atr / entry * 100) if sig.entry > 0 else 2.0
            leverage     = min(_calc_leverage(score, atr_pct), MAX_LEVERAGE)
            max_notional = max_margin * leverage
            notional     = min(risk_usd / sl_dist, max_notional)
            notional     = max(notional, 5.5)

            sym_info  = self.client.get_symbol_info(symbol)
            vol_place = int(sym_info.get("volumePlace", 0))
            min_size  = float(sym_info.get("minTradeNum", 0.001))
            qty       = max(round(notional / entry, vol_place), min_size)

            print(f"  [EX] {direction} {symbol} qty={qty} notional=${qty*entry:.2f} lev={leverage}x")

            # Funding rate check
            funding_rate     = self.client.get_funding_rate(symbol)
            funding_cost_24h = abs(funding_rate) * 3
            if funding_cost_24h > 0.005:
                print(f"  [EX] {symbol} skipped — funding {funding_rate*100:.3f}% too high")
                return False
            if funding_cost_24h > 0.003:
                risk_usd *= 0.5
                notional  = max(min(risk_usd / sl_dist, max_notional), 5.5)
                qty       = max(round(notional / entry, vol_place), min_size)
                print(f"  [EX] High funding ({funding_rate*100:.3f}%) — size halved")

            # Step 1: Set leverage and margin mode
            hold_side = "long" if direction == "LONG" else "short"
            self.client.set_margin_mode(symbol)
            # Try setting leverage twice — Bitget sometimes ignores first call
            for _lev_attempt in range(2):
                self.client.set_leverage(symbol, leverage, hold_side)
                time.sleep(0.3)

            # Step 2: Market entry — fire immediately
            # Orderflow signals are momentum-based: the edge is in acting on confirmed
            # large-trade + OB imbalance NOW. A limit order risks missing the move
            # entirely for negligible fill improvement (~$0.01 on our position sizes).
            # Spread on BTC/ETH/SOL perpetuals is typically 0.01-0.02% — acceptable.
            entry_side = "buy" if direction == "LONG" else "sell"
            oid        = _client_oid("entry")
            order      = self.client.place_market_order(
                symbol, entry_side, qty, client_oid=oid)
            order_id   = order.get("orderId", "") if order else ""
            time.sleep(1.0)  # brief pause for fill to register
            actual_price = self._get_fill_price(symbol, order_id) or entry
            print(f"  [EX] Market entry filled at {actual_price}")

            # Read actual leverage from position — verify Bitget honoured our setting
            try:
                time.sleep(0.5)
                pos_info = self.client.get_position(symbol)
                if pos_info:
                    raw_lev = (pos_info.get("leverage") or
                               pos_info.get("info", {}).get("leverage") or str(leverage))
                    pos_lev = int(float(str(raw_lev)))
                    if pos_lev > 0 and pos_lev != leverage:
                        print(f"  [EX] Leverage: requested {leverage}x, Bitget opened at {pos_lev}x")
                        if pos_lev > MAX_LEVERAGE:
                            # Bitget ignored our setting and opened at dangerous leverage
                            # Close immediately rather than trade at unintended risk
                            print(f"  [EX] ⚠️ Leverage {pos_lev}x exceeds MAX {MAX_LEVERAGE}x — closing position")
                            self.client.close_position(symbol, hold_side)
                            self.tg(f"⚠️ <b>Trade aborted — {symbol}</b>\n"
                               f"Bitget set {pos_lev}x instead of {leverage}x\n"
                               f"Position closed to protect risk limits.")
                            return False
                        leverage = pos_lev
            except Exception as _lev_e:
                print(f"  [EX] Leverage readback error: {_lev_e}")

            # Step 3: SL — retry 3x, close position if all attempts fail
            sl_order_id = ""
            sl_placed   = False
            for _attempt in range(3):
                try:
                    sl_oid      = _client_oid("sl")
                    sl_order    = self.client.place_sl_order(
                        symbol, qty, sl, hold_side, client_oid=sl_oid)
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
                self.tg(f"🚨 <b>TRADE CLOSED — SL could not be placed</b>\n{symbol} closed to protect capital.")
                return False

            # Step 4: Hybrid exit — fixed TP on 50%, trailing stop on remaining 50%
            #
            # TP1 (fixed limit, reduce-only):
            #   Closes exactly 50% of position at +1.6% — locks in real profit
            #   on every winning trade regardless of what happens after.
            #
            # Trailing stop (software, remaining 50%):
            #   Bitget's exchange-side moving_plan order was unreliable (see incident
            #   notes) — the bot now manages the trail itself in _check_position().
            #   Until TP1 fills, the runner is protected by the full-size SL placed
            #   in Step 3. Once TP1 crosses, SL moves to break-even and the monitor
            #   loop ratchets it toward peak price at trail_callback_pct.
            #
            tp1_order_id = ""
            tp2_order_id = ""

            # ── Step 4a: Fixed TP1 limit order (50% of position) ─────────────
            # Each piece is placed independently so a failure here doesn't affect
            # the SL already in place. Errors are logged verbosely.
            try:
                sym_info_t    = self.client.get_symbol_info(symbol)
                price_place_t = int(sym_info_t.get("pricePlace", 4))
                vol_place_t   = int(sym_info_t.get("volumePlace", 2))
                min_size      = float(sym_info_t.get("minTradeNum", 0.001))
            except Exception as _si:
                print(f"  [EX] ⚠️ sym_info fetch failed: {_si} — using defaults")
                price_place_t = 2
                vol_place_t   = 3
                min_size      = 0.001

            qty_tp1    = round(qty * TP1_CLOSE_PCT, vol_place_t)
            qty_runner = round(qty - qty_tp1, vol_place_t)
            can_split  = (qty_tp1 >= min_size and qty_runner >= min_size)
            close_side = "sell" if direction == "LONG" else "buy"
            tp1_full_close = not can_split

            # TP2 is the signal's real target (≥2R). It used to be shown in
            # Telegram but never placed, so the runner could only exit on the
            # trailing stop. Only use it if it lies beyond TP1.
            tp2_valid = tp2 > 0 and ((direction == "LONG" and tp2 > tp1) or
                                     (direction == "SHORT" and tp2 < tp1))

            if can_split:
                try:
                    tp1_result   = self.client.place_limit_order(
                        symbol, close_side, qty_tp1, tp1,
                        reduce_only=True, client_oid=_client_oid("tp1_fix"))
                    tp1_order_id = tp1_result.get("orderId", "") if tp1_result else ""
                    print(f"  [EX] ✅ Fixed TP1 limit: {close_side} {qty_tp1} @ {_fp(tp1)}")
                except Exception as _tp1e:
                    print(f"  [EX] ⚠️ TP1 limit order FAILED: {_tp1e}")
                    self.tg(f"⚠️ <b>TP1 failed — {symbol}</b>\n{str(_tp1e)[:200]}\nSL still protects the position.")
                if tp2_valid:
                    try:
                        tp2_result   = self.client.place_limit_order(
                            symbol, close_side, qty_runner, tp2,
                            reduce_only=True, client_oid=_client_oid("tp2_run"))
                        tp2_order_id = tp2_result.get("orderId", "") if tp2_result else ""
                        print(f"  [EX] ✅ Runner TP2 limit: {close_side} {qty_runner} @ {_fp(tp2)}")
                    except Exception as _tp2e:
                        print(f"  [EX] ⚠️ TP2 limit order FAILED: {_tp2e} — runner exits on trail only")
            else:
                # Too small to split — ONE TP for the full position at the real
                # target (tp2). Previously this sat at tp1 (1R), turning every
                # small trade into a 1:1 bet. The break-even move at tp1 and the
                # trail still protect it on the way.
                full_tp = tp2 if tp2_valid else tp1
                print(f"  [EX] Position too small to split "
                      f"(qty={qty} min={min_size}) — full-position TP at {_fp(full_tp)}")
                try:
                    tp1_result   = self.client.place_limit_order(
                        symbol, close_side, qty, full_tp,
                        reduce_only=True, client_oid=_client_oid("tp_full"))
                    tp1_order_id = tp1_result.get("orderId", "") if tp1_result else ""
                    print(f"  [EX] ✅ Full-position TP limit: {close_side} {qty} @ {_fp(full_tp)}")
                except Exception as _tp1e:
                    print(f"  [EX] ⚠️ Full-position TP order FAILED: {_tp1e}")
                    self.tg(f"⚠️ <b>TP failed — {symbol}</b>\n{str(_tp1e)[:200]}\nSL still protects the position.")

            # Trail callback = this trade's initial risk (1R) as % of entry.
            # The trail arms once the trade is up 1R and then never gives back
            # more than 1R from the peak.
            risk_pct_for_trail = abs(actual_price - sl) / actual_price * 100 if actual_price > 0 else 1.0
            trail_callback_pct = round(max(TRAIL_MIN_PCT, min(TRAIL_MAX_PCT, risk_pct_for_trail)), 2)

            # Record trade
            trade = ActiveTrade(
                symbol=symbol, direction=direction, entry_price=actual_price,
                size_total=qty, sl=sl, tp1=tp1, tp2=tp2, tp3=tp3,
                leverage=leverage, risk_usd=risk_usd, score=score,
                session=getattr(sig, "session", ""),
                confidence=getattr(sig, "confidence", ""),
                sl_order_id=sl_order_id, tp1_order_id=tp1_order_id,
                tp2_order_id=tp2_order_id,
                entry_equity=self.client.get_total_equity(),
                trail_callback_pct=trail_callback_pct,
                tp1_full_close=tp1_full_close,
                signal_id=getattr(sig, "signal_id", 0),
            )
            with self._lock:
                self.active_trades[symbol] = trade
                self.open_symbols.add(symbol)

            self.tg(self._fmt_open(trade, balance, qty * actual_price))
            print(f"  [EX] Trade opened ✅")
            return True

        except Exception as e:
            print(f"  [EX] Open trade error: {e}")
            self.tg(f"⚠️ <b>Trade execution error</b>\n{symbol} {direction}\n{str(e)[:200]}")
            return False

    def _open_trend_trade(self, sig, balance: float, avail: float) -> bool:
        """
        TREND entry: market order, stop at stop_mult × ATR(4h) from the fill,
        no take-profit — the position is managed only by the chandelier trail
        in _trend_trail(). Risk = TREND_RISK_PCT of equity.
        """
        symbol, direction = sig.symbol, sig.direction
        s        = 1 if direction == "LONG" else -1
        atr      = float(sig.atr)
        stop_d   = sig.stop_mult * atr
        if atr <= 0 or stop_d <= 0 or sig.entry <= 0:
            return False
        sl_dist  = stop_d / sig.entry
        risk_usd = balance * TREND_RISK_PCT
        leverage = max(1, min(TREND_LEVERAGE, MAX_LEVERAGE))
        notional = min(risk_usd / sl_dist, balance * TREND_MAX_NOTIONAL_PCT,
                       avail * 0.9 * leverage)
        if notional < 5.5:
            print(f"  [EX] {symbol} TREND skipped — notional ${notional:.2f} too small")
            return False

        funding_rate = self.client.get_funding_rate(symbol)
        if abs(funding_rate) * 3 > 0.005:
            print(f"  [EX] {symbol} TREND skipped — funding {funding_rate*100:.3f}% too high")
            return False

        sym_info  = self.client.get_symbol_info(symbol)
        vol_place = int(sym_info.get("volumePlace", 0))
        min_size  = float(sym_info.get("minTradeNum", 0.001))
        qty       = round(notional / sig.entry, vol_place)
        if qty < min_size:
            print(f"  [EX] {symbol} TREND skipped — qty {qty} < min {min_size}")
            return False

        hold_side = "long" if direction == "LONG" else "short"
        self.client.set_margin_mode(symbol)
        for _ in range(2):
            self.client.set_leverage(symbol, leverage, hold_side)
            time.sleep(0.3)

        order    = self.client.place_market_order(
            symbol, "buy" if direction == "LONG" else "sell", qty,
            client_oid=_client_oid("trend"))
        order_id = order.get("orderId", "") if order else ""
        time.sleep(1.0)
        fill = self._get_fill_price(symbol, order_id) or sig.entry
        sl   = fill - s * stop_d

        sl_order_id = ""
        for attempt in range(3):
            try:
                r = self.client.place_sl_order(symbol, qty, sl, hold_side,
                                               client_oid=_client_oid("sl"))
                sl_order_id = r.get("orderId", "") if r else ""
                if sl_order_id:
                    break
            except Exception as e:
                print(f"  [EX] TREND SL attempt {attempt+1} failed: {e}")
                time.sleep(0.5)
        if not sl_order_id:
            self.client.close_position(symbol, hold_side)
            self.tg(f"🚨 <b>TRADE CLOSED — SL could not be placed</b>\n{symbol} closed to protect capital.")
            return False

        trade = ActiveTrade(
            symbol=symbol, direction=direction, entry_price=fill, size_total=qty,
            sl=sl, tp1=0.0, tp2=0.0, tp3=0.0, leverage=leverage,
            risk_usd=qty * stop_d, score=sig.score, session="", confidence="trend",
            sl_order_id=sl_order_id, entry_equity=balance,
            trail_callback_pct=0.0, peak_price=fill,
            signal_id=getattr(sig, "signal_id", 0),
            regime="TREND", trend_atr=atr, trend_mult=sig.trail_mult,
        )
        with self._lock:
            self.active_trades[symbol] = trade
            self.open_symbols.add(symbol)
        self._persist(trade)
        self.tg(
            f"{_BOT_NAME} · {self.label} 📈 <b>TREND {direction} — {symbol}</b>\n\n"
            f"<b>Entry</b>     {_fp(fill)} · {leverage}x\n"
            f"<b>Notional</b>  ~${qty * fill:.2f}\n"
            f"<b>Risk</b>      ${qty * stop_d:.2f} ({qty * stop_d / balance * 100:.2f}%)\n"
            f"🛑 <b>SL</b>   {_fp(sl)}  ({sl_dist*100:.2f}%)\n"
            f"🏃 Trail {sig.trail_mult:g}× ATR behind the best price · no fixed TP\n"
            f"<i>{'; '.join(sig.reasons[:3])}</i>\n"
            f"<b>Wallet:</b> ${balance:.2f}  |  <i>{_now()}</i>")
        print(f"  [EX] TREND opened ✅ {symbol} {direction} qty={qty} fill={fill} sl={sl}")
        return True

    def _trend_trail(self, trade: ActiveTrade, price: float):
        """Chandelier exit: SL trails trend_mult × ATR behind the best price."""
        if trade.trend_atr <= 0 or trade.trend_mult <= 0:
            return
        if trade.peak_price <= 0:
            trade.peak_price = trade.entry_price
        if trade.direction == "LONG":
            trade.peak_price = max(trade.peak_price, price)
            cand = trade.peak_price - trade.trend_mult * trade.trend_atr
            if cand > trade.sl * (1 + TREND_TRAIL_STEP_PCT):
                self._move_sl(trade, cand, f"Trend trail: peak {_fp(trade.peak_price)}")
                self._persist(trade)
        else:
            trade.peak_price = min(trade.peak_price, price)
            cand = trade.peak_price + trade.trend_mult * trade.trend_atr
            if cand < trade.sl * (1 - TREND_TRAIL_STEP_PCT):
                self._move_sl(trade, cand, f"Trend trail: peak {_fp(trade.peak_price)}")
                self._persist(trade)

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
            # Don't check for at least 90 seconds after open —
            # Bitget API has propagation lag and returns empty immediately after fill.
            # This was causing phantom closes on brand new positions.
            age_seconds = time.time() - trade.open_time
            if age_seconds < 90:
                return

            # Use the unfiltered all-positions endpoint and match locally, same as
            # on_signal()'s "definitive source of truth" check. The symbol-filtered
            # get_position(symbol) query was intermittently returning empty for a
            # symbol whose position was still genuinely open on Bitget (propagation
            # lag on the filtered query, not the account-wide one), which caused
            # real open positions to get declared closed and abandoned by the bot.
            all_positions = self.client.get_positions()
            sig_sym       = _bg_symbol(trade.symbol)
            pos           = next((p for p in all_positions
                                   if p.get("symbol", "").upper() == sig_sym), None)
            pos_size = float(pos.get("total", 0)) if pos else 0
            try:
                sym_info = self.client.get_symbol_info(trade.symbol)
                min_sz   = float(sym_info.get("minTradeNum", 0.001))
            except Exception:
                min_sz = 0.001

            if pos is None or pos_size < min_sz:
                # Require 6 consecutive empty reads (~60s) before confirming close —
                # a real close is permanent, a propagation glitch clears within a
                # few reads. Combined with the unfiltered query above, this should
                # only fire on genuine closes.
                trade._close_strikes = getattr(trade, "_close_strikes", 0) + 1
                if trade._close_strikes >= 6:
                    self._handle_close(trade)
                else:
                    print(f"  [CHECK] {trade.symbol}: position appears gone "
                          f"(strike {trade._close_strikes}/6) — confirming...")
                return
            else:
                trade._close_strikes = 0

            current_price = self.client.get_price(trade.symbol)
            if current_price <= 0:
                current_price = float(pos.get("markPrice") or
                                      pos.get("info", {}).get("markPrice") or 0)

            if trade.regime == "TREND":
                if current_price > 0:
                    self._trend_trail(trade, current_price)
                if (time.time() - trade.open_time) / 3600 >= TREND_MAX_HOLD_H:
                    self._handle_timeout(trade)
                return

            # ── Pre-TP1 software trailing stop ──
            # Old behaviour: a one-shot trigger that waited for the trade to peak
            # at +1.5% and then fully round-trip back to +0.1% before doing
            # anything — by the time it fired, the entire favourable move had
            # already been given back, and it only ever flattened to break-even.
            # That's exactly the "closed at break-even after a big run-up"
            # symptom. Now it continuously ratchets the SL toward the peak
            # price once the move clears trail_callback_pct, the same
            # mechanism (and same per-trade callback %) used post-TP1 —
            # so it locks in a growing share of the peak instead of waiting
            # for a full retrace.
            if current_price > 0 and not trade.tp1_hit and trade.trail_callback_pct > 0:
                if trade.direction == "SHORT":
                    pnl_pct = (trade.entry_price - current_price) / trade.entry_price * 100
                else:
                    pnl_pct = (current_price - trade.entry_price) / trade.entry_price * 100

                if pnl_pct > trade.peak_profit_pct:
                    trade.peak_profit_pct = pnl_pct
                    trade.peak_price       = current_price
                    if pnl_pct >= 1.0:
                        print(f"  [SW-TRAIL] {trade.symbol}: new peak +{pnl_pct:.2f}%")

                # Arm the trail once the peak clears the callback distance —
                # avoids trailing at a distance tighter than normal noise.
                if (not trade.sw_trail_locked
                        and trade.peak_profit_pct >= trade.trail_callback_pct):
                    trade.sw_trail_locked = True
                    print(f"  [SW-TRAIL] {trade.symbol}: armed at peak +{trade.peak_profit_pct:.2f}% "
                          f"— trailing {trade.trail_callback_pct}% behind price")
                    self.tg(f"🛡️ <b>SW Trail Armed — {trade.symbol}</b>\n"
                       f"Peak +{trade.peak_profit_pct:.1f}% — now trailing "
                       f"{trade.trail_callback_pct}% behind the peak (pre-TP1)\n"
                       f"<i>{_now()}</i>")

                if trade.sw_trail_locked and trade.peak_price > 0:
                    if trade.direction == "LONG":
                        candidate_sl = trade.peak_price * (1 - trade.trail_callback_pct / 100)
                        if candidate_sl > trade.sl * (1 + SW_TRAIL_MIN_STEP_PCT):
                            self._move_sl(trade, candidate_sl,
                                          f"Pre-TP1 trail: peak {_fp(trade.peak_price)}")
                    else:
                        candidate_sl = trade.peak_price * (1 + trade.trail_callback_pct / 100)
                        if candidate_sl < trade.sl * (1 - SW_TRAIL_MIN_STEP_PCT):
                            self._move_sl(trade, candidate_sl,
                                          f"Pre-TP1 trail: peak {_fp(trade.peak_price)}")

            # TP1 crossed: move SL to break-even and activate the software trail
            # on the runner. This used to only send a notification and never
            # actually moved the stop — the runner rode the full-size SL all
            # the way back down if price reversed. Now break-even is real.
            # Also applies to tp1_full_close trades: their single TP sits at the
            # tp2 target, so crossing tp1 moves the whole position to break-even.
            if not trade.tp1_hit and current_price > 0 and trade.tp1 > 0:
                tp1_crossed = (trade.direction == "LONG"  and current_price >= trade.tp1) or \
                              (trade.direction == "SHORT" and current_price <= trade.tp1)
                if tp1_crossed:
                    trade.tp1_hit    = True
                    trade.peak_price = current_price
                    # Never regress the SL — the pre-TP1 trail may have already
                    # locked in more than break-even by the time price reaches TP1.
                    if trade.direction == "LONG":
                        be_target = max(trade.entry_price, trade.sl)
                    else:
                        be_target = min(trade.entry_price, trade.sl)
                    pnl_est = self._calc_partial_pnl(trade, current_price, trade.size_total)
                    sign    = "+" if pnl_est >= 0 else ""
                    print(f"  [EX] TP1 crossed on {trade.symbol} — moving SL to break-even, "
                          f"activating {trade.trail_callback_pct}% software trail")
                    self._move_sl(trade, be_target, "TP1 hit → break-even")
                    self.tg(f"✅ <b>TP1 CROSSED — {trade.symbol}</b>\n"
                       f"Price {_fp(current_price)} reached TP1 {_fp(trade.tp1)}\n"
                       f"🎯 SL moved to {_fp(be_target)} — runner now on "
                       f"{trade.trail_callback_pct}% software trail\n"
                       f"Unrealised: ${sign}{pnl_est:.2f}\n"
                       f"<i>{_now()}</i>")

            # Post-TP1 continuous software trail: ratchet the SL toward the best
            # price seen so far, capped at trail_callback_pct behind the peak.
            # Never loosens — only fires once improvement clears the min step,
            # so this doesn't hammer the API on every 10s tick.
            elif (trade.tp1_hit
                  and current_price > 0 and trade.trail_callback_pct > 0):
                if trade.direction == "LONG":
                    if current_price > trade.peak_price:
                        trade.peak_price = current_price
                    candidate_sl = trade.peak_price * (1 - trade.trail_callback_pct / 100)
                    if candidate_sl > trade.sl * (1 + SW_TRAIL_MIN_STEP_PCT):
                        print(f"  [SW-TRAIL] {trade.symbol}: new peak {_fp(trade.peak_price)} "
                              f"— ratcheting SL up")
                        self._move_sl(trade, candidate_sl,
                                      f"Software trail: peak {_fp(trade.peak_price)}")
                else:
                    if trade.peak_price == 0 or current_price < trade.peak_price:
                        trade.peak_price = current_price
                    candidate_sl = trade.peak_price * (1 + trade.trail_callback_pct / 100)
                    if candidate_sl < trade.sl * (1 - SW_TRAIL_MIN_STEP_PCT):
                        print(f"  [SW-TRAIL] {trade.symbol}: new peak {_fp(trade.peak_price)} "
                              f"— ratcheting SL down")
                        self._move_sl(trade, candidate_sl,
                                      f"Software trail: peak {_fp(trade.peak_price)}")

            # 48h timeout — force close
            if (time.time() - trade.open_time) / 3600 >= 48:
                self._handle_timeout(trade)

        except Exception as e:
            print(f"  [CHECK] {trade.symbol}: {e}")

    def _live_size(self, trade: ActiveTrade) -> float:
        """Current open size for this trade, from the unfiltered positions
        endpoint (the symbol-filtered one has propagation lag — see
        _check_position). Bitget v2 reports size as `total`; the old code read
        ccxt's `contracts`, which Bitget never returns, so after TP1 filled the
        new SL was always sent for the original full size."""
        sig_sym = _bg_symbol(trade.symbol)
        for p in self.client.get_positions():
            if (p.get("symbol", "").upper() == sig_sym and
                    p.get("holdSide", "").lower() == trade.hold_side):
                return float(p.get("total", 0) or 0)
        return 0.0

    def _place_sl_with_retry(self, trade: ActiveTrade, size: float,
                             price: float, attempts: int = 3) -> str:
        last_err = None
        for i in range(attempts):
            try:
                res = self.client.place_sl_order(
                    trade.symbol, size, price, trade.hold_side,
                    client_oid=_client_oid("sl_mv"))
                oid = res.get("orderId", "") if res else ""
                if oid:
                    return oid
                last_err = "no orderId returned"
            except Exception as e:
                last_err = e
            time.sleep(0.5 * (i + 1))
        raise Exception(f"SL placement failed after {attempts} attempts: {last_err}")

    def _move_sl(self, trade: ActiveTrade, new_sl_price: float, reason: str):
        # Read the size BEFORE cancelling anything, so a failed read can't
        # leave the position without a stop.
        try:
            rem_size = self._live_size(trade)
        except Exception as e:
            print(f"  [EX] SL move skipped — position read failed: {e}")
            return
        if rem_size <= 0:
            print(f"  [EX] SL move skipped — no open size for {trade.symbol}")
            return

        old_sl = trade.sl
        self.client.cancel_tpsl_orders(trade.symbol)
        time.sleep(0.3)
        try:
            trade.sl_order_id = self._place_sl_with_retry(trade, rem_size, new_sl_price)
            trade.sl          = new_sl_price
            print(f"  [EX] SL moved to {new_sl_price} size={rem_size} ({reason})")
            self.tg(f"🔒 <b>SL moved</b> — {trade.symbol}\n{reason}: SL → {_fp(new_sl_price)}")
            return
        except Exception as e:
            print(f"  [EX] SL move failed: {e} — restoring previous SL {old_sl}")

        # The old stop is already cancelled: put it back, or flatten.
        try:
            trade.sl_order_id = self._place_sl_with_retry(trade, rem_size, old_sl)
            self.tg(f"⚠️ <b>SL move failed — {trade.symbol}</b>\n"
                    f"Kept previous SL {_fp(old_sl)}.")
        except Exception as e2:
            print(f"  [EX] Could not restore SL: {e2} — closing position")
            self.client.close_position(trade.symbol, trade.hold_side)
            self.tg(f"🚨 <b>{trade.symbol} closed at market</b>\n"
                    f"Stop could not be re-placed after a trail update.\n{str(e2)[:200]}")

    def fetch_close_result(self, symbol: str, direction: str,
                           opened_at: float,
                           closed_after: float = None) -> Optional[dict]:
        """Realised result of the most recent closed position for symbol/side
        opened at or after `opened_at` (unix seconds). Uses Bitget's position
        history, which includes fees and funding. Returns None if unavailable."""
        hold_side = "long" if direction == "LONG" else "short"
        try:
            rows = self.client.get_position_history(symbol, (opened_at - 120) * 1000)
        except Exception as e:
            print(f"  [EX] position history unavailable for {symbol}: {e}")
            return None
        rows = [r for r in rows
                if str(r.get("holdSide", "")).lower() == hold_side
                and float(r.get("ctime", 0) or 0) >= (opened_at - 120) * 1000
                and (closed_after is None or
                     float(r.get("utime", 0) or 0) >= (closed_after - 60) * 1000)]
        if not rows:
            return None
        r = max(rows, key=lambda x: float(x.get("utime", 0) or 0))
        try:
            open_px  = float(r.get("openAvgPrice", 0) or 0)
            close_px = float(r.get("closeAvgPrice", 0) or 0)
            size     = float(r.get("openTotalPos", 0) or r.get("closeTotalPos", 0) or 0)
            net      = float(r.get("netProfit", 0) or 0)
            fees     = (float(r.get("openFee", 0) or 0) + float(r.get("closeFee", 0) or 0))
        except (TypeError, ValueError):
            return None
        notional = open_px * size
        return {
            "entry":       open_px,
            "exit":        close_px,
            "net_pnl_usd": net,
            "fees_usd":    fees,
            "pnl_pct":     net / notional if notional > 0 else 0.0,
            "source":      "bitget_history",
        }

    def _estimate_close_result(self, trade: ActiveTrade) -> dict:
        """Fallback when position history is unavailable: mark price + estimated
        taker fees on both sides."""
        try:
            px = self.client.get_price(trade.symbol)
        except Exception:
            px = 0.0
        if px <= 0 or trade.entry_price <= 0:
            return {"entry": trade.entry_price, "exit": px, "net_pnl_usd": 0.0,
                    "fees_usd": 0.0, "pnl_pct": 0.0, "source": "unknown"}
        notional = trade.entry_price * trade.size_total
        fees = 2 * TAKER_FEE * notional
        if trade.tp1_hit and not trade.tp1_full_close and trade.tp1 > 0:
            # TP1's reduce-only limit closed part of the position at tp1.
            q1 = trade.size_tp1
            gross_usd = (self._calc_partial_pnl(trade, trade.tp1, q1)
                         + self._calc_partial_pnl(trade, px, trade.size_total - q1))
        else:
            gross_usd = self._calc_partial_pnl(trade, px, trade.size_total)
        net = gross_usd - fees
        return {"entry": trade.entry_price, "exit": px,
                "net_pnl_usd": net, "fees_usd": -fees,
                "pnl_pct": net / notional if notional > 0 else 0.0, "source": "estimate"}

    def _handle_close(self, trade: ActiveTrade):
        print(f"  [EX] Position closed: {trade.symbol}")
        # Leftover reduce-only TP limits must not linger after the position is gone.
        for oid in (trade.tp1_order_id, trade.tp2_order_id):
            if oid:
                self.client.cancel_order(trade.symbol, oid)

        equity_now = self.client.get_total_equity()
        # Recovered positions don't know their real open time (open_time is the
        # restart time), so search a wider window but require the close to be
        # after we started tracking.
        opened_at = (trade.open_time if trade.session != "RECOVERED"
                     else time.time() - 7 * 86400)
        result = self.fetch_close_result(trade.symbol, trade.direction, opened_at,
                                         closed_after=trade.open_time)
        if result is None:
            result = self._estimate_close_result(trade)
            print(f"  [EX] {trade.symbol} close P&L (estimate) — no Bitget position history")
        # Realised net P&L of THIS trade. The old equity delta also counted
        # unrealised moves of every other open position.
        total_pnl = result["net_pnl_usd"]
        result["r_mult"] = total_pnl / trade.risk_usd if trade.risk_usd > 0 else 0.0
        self.tracker.record(total_pnl)

        self._drop_state(trade)
        for cb in self.close_callbacks:
            try:
                cb(trade, result)
            except Exception as e:
                print(f"  [EX] close callback error: {e}")

        hold_hours = (time.time() - trade.open_time) / 3600
        risk_usd   = trade.risk_usd if trade.risk_usd > 0 else 1
        r_multiple = total_pnl / risk_usd if risk_usd else 0
        if r_multiple > 2.0:   outcome = "WIN_TP3"
        elif r_multiple > 0.5: outcome = "WIN_TP2"
        elif r_multiple > 0:   outcome = "WIN_TP1"
        elif hold_hours >= 47: outcome = "TIMEOUT"
        else:                  outcome = "LOSS"

        # ML outcome recording is handled by the scanner's outcome tracker thread.
        # It polls the signals DB and marks WIN/LOSS independently.
        print(f"  [ML] Trade closed: {trade.symbol} {outcome} {r_multiple:.2f}R")

        self.tg(self._fmt_close(trade, equity_now, total_pnl,
                                estimated=result.get("source") != "bitget_history"))
        with self._lock:
            self.active_trades.pop(trade.symbol, None)
            self.open_symbols.discard(trade.symbol)

    def _handle_timeout(self, trade: ActiveTrade):
        print(f"  [EX] max-hold timeout on {trade.symbol}")
        self.client.cancel_tpsl_orders(trade.symbol)
        time.sleep(0.5)
        self.client.close_position(trade.symbol, trade.hold_side)
        self.tg(f"⏰ <b>MAX HOLD TIMEOUT</b> — {trade.symbol}\nPosition closed at market.")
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
        if trade.entry_price <= 0:
            return 0.0
        price_diff = exit_price - trade.entry_price
        if trade.direction == "SHORT":
            price_diff = -price_diff
        return round(price_diff * qty, 4)

    def _fmt_open(self, t: ActiveTrade, balance: float, notional: float) -> str:
        sl_pct       = abs(t.entry_price - t.sl) / t.entry_price * 100
        tp2_pct      = abs(t.tp2 - t.entry_price) / t.entry_price * 100
        rr           = tp2_pct / sl_pct if sl_pct > 0 else 0
        if t.tp1_full_close:
            tp_line    = (f"💰 <b>BE</b>   {_fp(t.tp1)}  (+{abs(t.tp1-t.entry_price)/t.entry_price*100:.1f}%) "
                          f"— SL to break-even (position too small to split; TP2 closes 100%)\n")
        else:
            tp_line    = (f"💰 <b>TP1</b>  {_fp(t.tp1)}  (+{abs(t.tp1-t.entry_price)/t.entry_price*100:.1f}%) "
                          f"— closes 50% fixed\n")
        trail_line = (f"🏃 <b>Trail</b> {t.trail_callback_pct}% (1R) software trail — "
                      f"arms at +1R\n")
        return (
            f"{_BOT_NAME} · {self.label} <b>TRADE OPENED — {t.symbol}</b>\n"
            f"{t.confidence} · Score {t.score:.1f} · {t.session}\n\n"
            f"<b>Entry</b>     {_fp(t.entry_price)}\n"
            f"<b>Direction</b> {t.direction} · <b>{t.leverage}x</b>\n"
            f"<b>Notional</b>  ~${notional:.2f}\n"
            f"<b>Risk</b>      ${t.risk_usd:.2f}\n\n"
            f"🛑 <b>SL</b>   {_fp(t.sl)}  ({sl_pct:.2f}%)\n"
            f"{tp_line}"
            f"{trail_line}"
            f"💰 <b>TP2</b>  {_fp(t.tp2)}  (+{tp2_pct:.1f}%)  R/R {rr:.1f}x\n\n"
            f"<b>Wallet:</b> ${balance:.2f}  |  <i>{_now()}</i>"
        )

    def _fmt_close(self, t: ActiveTrade, equity: float, total_pnl: float,
                   estimated: bool = False) -> str:
        sign    = "+" if total_pnl >= 0 else ""
        emoji   = "🏆" if total_pnl > 0 else "🛑"
        outcome = "WIN" if total_pnl > 0 else "LOSS"
        hold_h  = (time.time() - t.open_time) / 3600
        pnl_pct = total_pnl / t.entry_equity * 100 if t.entry_equity > 0 else 0
        return (
            f"{_BOT_NAME} · {self.label} {emoji} <b>TRADE CLOSED — {outcome}</b>\n"
            f"{t.symbol} {t.direction}\n\n"
            f"Entry:  {_fp(t.entry_price)}\n"
            f"P&L:    <b>${sign}{total_pnl:.2f}</b> ({sign}{pnl_pct:.2f}% of wallet)"
            f"{' (estimate)' if estimated else ''}\n"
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
    """
    Leverage for a REVERSAL strategy — intentionally conservative.

    Reversal trades are counter-trend by definition. High leverage on a
    counter-trend setup means a small adverse continuation wipes the position
    before the reversal plays out. The old logic rewarded low ATR with extra
    leverage, producing 17x on BTC cascades — wrong for this strategy.

    New logic: start low, scale modestly with score, REDUCE on low ATR
    because tight ATR = tight SL = more likely to stop out on noise.

    Score 9+  → 10x base (high conviction but still a counter-trend bet)
    Score 7-9 → 8x base
    Score 5-7 → 6x base
    Score <5  → 4x base

    ATR adjustment:
    - atr >= 3%: very volatile, reduce 2x (wider swings = more risk)
    - atr < 0.8%: tight/ranging, reduce 2x (tight SL = stop hunted easily)
    - 0.8-3%: normal range, no adjustment
    """
    if   score >= 9.0: base_lev = 10
    elif score >= 7.0: base_lev = 8
    elif score >= 5.0: base_lev = 6
    else:              base_lev = 4

    if   atr_pct >= 3.0: base_lev = max(3, base_lev - 2)  # very volatile
    elif atr_pct < 0.8:  base_lev = max(3, base_lev - 2)  # too tight, stop hunt risk

    return min(base_lev, MAX_LEVERAGE)


if __name__ == "__main__":
    print("Testing Bitget connection(s)...")
    accounts = load_account_configs()
    if not accounts:
        print("No API key — set BITGET_API_KEY (or BITGET_API_KEY_1) in .env")
    for account in accounts:
        print(f"\n[{account.label}]")
        client = BitgetClient(account.bitget_api_key, account.bitget_secret_key,
                              account.bitget_passphrase)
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
 