"""Offline checks for the trading-bot fixes. Fake Bitget client, no network."""
import os, sys, time, sqlite3, tempfile
data_dir = tempfile.mkdtemp(prefix="tbtest_")
os.environ["DATA_DIR"] = data_dir
for k in list(os.environ):
    if k.startswith(("BITGET_", "TELEGRAM_")):
        del os.environ[k]
sys.path.insert(0, sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import trade_executor as te
import orderflow_scanner as sc

te.time.sleep = lambda *_: None          # skip executor pauses
results = []
def check(name, cond, detail=""):
    results.append(cond)
    print(("PASS " if cond else "FAIL ") + name + (f"  [{detail}]" if detail else ""))

# ── 1. get_btc_regime returns a dict on refresh ─────────────────────
class FakeEx:
    def fetch_ohlcv(self, sym, tf, limit=100):
        return [[i, 100, 101, 99, 100 + i * 0.1, 10] for i in range(limit)]
sc._ex = FakeEx()
sc._btc_regime_cache["ts"] = 0
r = sc.get_btc_regime()
check("get_btc_regime returns dict on refresh", isinstance(r, dict) and "val" in r, str(r))

# ── 2. 15m analysis ignores the forming candle ──────────────────────
class FakeEx2:
    def fetch_ohlcv(self, sym, tf, limit=60):
        bars = [[i, 100, 101, 99, 100, 10] for i in range(limit - 1)]
        bars.append([limit, 100, 130, 99, 125, 500])   # forming: huge vol/wick
        return bars
sc._ex = FakeEx2()
a = sc.get_ohlcv_analysis("SOLUSDT")
check("vol spike from closed candle only", a["vol_spike"] == 1.0, a["vol_spike"])
check("live price = forming close", a["close"] == 125, a["close"])
check("raw arrays keep forming candle for sweep logic", a["highs"][-1] == 130)

# ── Fake Bitget client ──────────────────────────────────────────────
class FakeClient:
    key = "k"
    def __init__(self):
        self.calls = []; self.pos_total = 0.0; self.fail_sl_prices = set()
        self.history = []
    def get_total_equity(self): return 1000.0
    def get_balance(self): return 1000.0
    def get_positions(self, symbol=None):
        return ([{"symbol": "SOLUSDT", "holdSide": "long", "total": str(self.pos_total)}]
                if self.pos_total > 0 else [])
    def get_position(self, symbol):
        p = self.get_positions(); return p[0] if p else None
    def get_symbol_info(self, s): return {"volumePlace": 2, "pricePlace": 3, "minTradeNum": 0.01}
    def get_funding_rate(self, s): return 0.0001
    def set_margin_mode(self, s): return True
    def set_leverage(self, *a): return True
    def place_market_order(self, sym, side, qty, client_oid=None):
        self.calls.append(("market", side, qty)); self.pos_total = qty; return {"orderId": "E1"}
    def get_order_fills(self, s, oid): return [{"price": "100.0"}]
    def place_sl_order(self, sym, size, price, hold_side, client_oid=None):
        if round(price, 6) in self.fail_sl_prices:
            raise Exception("rejected")
        self.calls.append(("sl", size, round(price, 4))); return {"orderId": f"SL{len(self.calls)}"}
    def place_limit_order(self, sym, side, size, price, reduce_only=False, client_oid=None):
        self.calls.append(("limit", side, size, round(price, 4), reduce_only)); return {"orderId": f"L{len(self.calls)}"}
    def cancel_tpsl_orders(self, s): self.calls.append(("cancel_tpsl",)); return True
    def cancel_order(self, s, oid): self.calls.append(("cancel", oid)); return True
    def close_position(self, s, hs): self.calls.append(("close", hs)); self.pos_total = 0; return True
    def get_price(self, s): return 101.0
    def get_position_history(self, s, start_ms): return self.history

acct = te.AccountConfig("Test", "", "", "", "", "")
ex = te.TradeExecutor(acct)
ex._running = False
fc = FakeClient(); ex.client = fc

# ── 3. Entry: TP1 50% at 1R, runner TP2 at target, trail = 1R ───────
sig = te.Signal(symbol="SOL/USDT", direction="LONG", entry=100.0, sl=98.0,
                tp1=102.0, tp2=104.5, tp3=104.5, atr=1.0, score=7.0)
ok = ex._open_trade(sig)
t = ex.active_trades.get("SOL/USDT")
qty = [c for c in fc.calls if c[0] == "market"][0][2]
limits = [c for c in fc.calls if c[0] == "limit"]
check("trade opened", ok and t is not None)
check("TP1 limit 50% at 102", any(c[2] == round(qty / 2, 2) and c[3] == 102.0 for c in limits), limits)
check("runner TP2 limit placed at 104.5", any(c[3] == 104.5 and c[4] for c in limits), limits)
check("trail callback = 1R (2%)", t.trail_callback_pct == 2.0, t.trail_callback_pct)
check("tp order ids stored", bool(t.tp1_order_id and t.tp2_order_id))

# ── 4. SL move after TP1 filled uses remaining size ─────────────────
fc.pos_total = round(qty / 2, 2); fc.calls.clear()
ex._move_sl(t, 100.0, "test BE")
sl_calls = [c for c in fc.calls if c[0] == "sl"]
check("SL re-placed with remaining size", sl_calls and sl_calls[-1][1] == round(qty / 2, 2), sl_calls)

# 4b. new SL rejected -> previous SL restored
fc.calls.clear(); fc.fail_sl_prices = {101.0}
ex._move_sl(t, 101.0, "test fail")
sl_calls = [c for c in fc.calls if c[0] == "sl"]
check("failed move restores previous SL", sl_calls and sl_calls[-1][2] == 100.0 and t.sl == 100.0, sl_calls)

# 4c. both rejected -> position closed
fc.calls.clear(); fc.fail_sl_prices = {101.0, 100.0}
ex._move_sl(t, 101.0, "test fail2")
check("unrestorable SL -> position closed", ("close", "long") in fc.calls, fc.calls)
fc.fail_sl_prices = set()

# ── 5. Close: realised P&L from history, callbacks, leftover orders ─
got = {}
ex.close_callbacks.append(lambda tr, res: got.update(res))
fc.history = [{"holdSide": "long", "ctime": str(int((t.open_time - 5) * 1000)),
               "utime": str(int(time.time() * 1000)), "openAvgPrice": "100",
               "closeAvgPrice": "102", "openTotalPos": str(qty),
               "netProfit": "1.85", "openFee": "-0.06", "closeFee": "-0.06"}]
fc.calls.clear()
ex._handle_close(t)
check("close result from position history", got.get("source") == "bitget_history" and got.get("net_pnl_usd") == 1.85, got)
check("r multiple computed", abs(got.get("r_mult", 0) - 1.85 / t.risk_usd) < 1e-9, got.get("r_mult"))
check("leftover TP orders cancelled", sum(1 for c in fc.calls if c[0] == "cancel") == 2, fc.calls)
check("daily tracker uses realised pnl", abs(ex.tracker.pnl_usd - 1.85) < 1e-9, ex.tracker.pnl_usd)

# ── 6. Scanner: log only executed signals, label via callback ───────
class StubEx:
    label = "stub"
    def __init__(self, accept): self.accept = accept; self.active_trades = {}; self.close_callbacks = []
    def on_signal(self, s):
        if not self.accept: return False
        self.active_trades[s.symbol] = te.ActiveTrade(
            symbol=s.symbol, direction=s.direction, entry_price=100.37, size_total=1,
            sl=s.sl, tp1=s.tp1, tp2=s.tp2, tp3=s.tp3, leverage=5, risk_usd=10,
            score=7, session="", confidence="")
        return True
    def tg(self, m): pass

sc._ACCOUNTS = []
sc.REVERSAL_MODE = "live"   # these checks cover live execution logging
scanner = sc.Scanner()
row = {"ts": "2026-12-13T00:00:00+00:00", "symbol": "SOLUSDT", "direction": "LONG",
       "entry": 100.0, "sl": 98.0, "tp": 104.5, "atr": 1.0, "ml_prob": 0.5, "score": 7.0,
       "outcome": None, "pnl_pct": None, "hold_min": None, "source": "REVERSAL"}
base = {"symbol": "SOLUSDT", "direction": "LONG", "entry": 100.0, "sl": 98.0, "tp": 104.5,
        "atr": 1.0, "sl_pct": 0.02, "tp_pct": 0.045, "ob_ratio": 2.1, "large_trades": 2,
        "coin_rsi": 35, "htf_rsi": 30, "vol_spike": 1.8, "wick": 0.4, "funding": 0.0,
        "ml_prob": 0.5, "score": 7.0, "is_liq": False, "swept": False, "sweep_level": 0}

def n_rows():
    c = sqlite3.connect(sc.DB_PATH); n = c.execute("SELECT COUNT(*) FROM signals").fetchone()[0]; c.close(); return n

scanner.executors = [StubEx(False)]
scanner._fire(dict(base, _db_row=dict(row)))
check("rejected signal NOT logged", n_rows() == 0)

stub = StubEx(True); scanner.executors = [stub]
stub.close_callbacks.append(scanner._on_trade_closed)
scanner._fire(dict(base, _db_row=dict(row)))
c = sqlite3.connect(sc.DB_PATH)
r = c.execute("SELECT id, entry, executed, source FROM signals").fetchone(); c.close()
check("executed signal logged with fill price", r and r[1] == 100.37 and r[2] == 1.0, r)
tr = stub.active_trades["SOL/USDT"]
check("trade linked to signal id", tr.signal_id == r[0])
scanner._on_trade_closed(tr, {"net_pnl_usd": -10.2, "pnl_pct": -0.021, "exit": 98.0,
                              "r_mult": -1.02, "source": "bitget_history"})
c = sqlite3.connect(sc.DB_PATH)
o = c.execute("SELECT outcome, r_mult, net_pnl_usd FROM signals WHERE id=?", (r[0],)).fetchone(); c.close()
check("outcome labelled from realised result", o == ("LOSS", -1.02, -10.2), o)
check("count_completed counts clean rows", sc.count_completed() == 1)
check("second close for same signal ignored",
      sc.update_outcome(r[0], "WIN", 0.1, 1) is False)

# legacy row (source NULL) excluded from ML count
c = sqlite3.connect(sc.DB_PATH)
c.execute("INSERT INTO signals (symbol, direction, outcome) VALUES ('ETHUSDT','LONG','WIN')"); c.commit(); c.close()
check("legacy rows excluded from ML count", sc.count_completed() == 1)

# ── 7. Quant scoring on closed candles runs ─────────────────────────
import pandas as pd, numpy as np
idx = pd.date_range("2026-01-01", periods=201, freq="h")
px = 100 + np.cumsum(np.random.default_rng(1).normal(0.05, 0.5, 201))
df = pd.DataFrame({"Open": px, "High": px + 0.6, "Low": px - 0.6, "Close": px + 0.1, "Vol": 100.0}, index=idx)
sc._q_get_htf_bias = lambda: "LONG"
out = sc._q_score("SOL/USDT", sc._q_enrich(df.iloc[:-1]), sc._q_enrich(df.iloc[:-1]),
                  sc._q_enrich(df.iloc[:-1]), live_price=float(df["Close"].iloc[-1]))
if out:
    r1 = abs(out["entry"] - out["sl"]); r_tp1 = abs(out["tp1"] - out["entry"])
    check("quant TP1 = 1R", abs(r1 - r_tp1) < 1e-6, (r1, r_tp1))
else:
    check("quant scorer ran (no signal on synthetic data)", True)

print(f"\n{sum(results)}/{len(results)} passed")
sys.exit(0 if all(results) else 1)
