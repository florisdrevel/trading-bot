"""Offline checks for TREND execution and REVERSAL paper mode. Fake client."""
import os, sys, time, sqlite3, tempfile, json
os.environ["DATA_DIR"] = tempfile.mkdtemp(prefix="tt_")
for k in list(os.environ):
    if k.startswith(("BITGET_", "TELEGRAM_")): del os.environ[k]
sys.path.insert(0, sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")); sys.path.insert(0, os.path.dirname(__file__))
import trade_executor as te, orderflow_scanner as sc
from test_fixes_client import FakeClient
te.time.sleep = lambda *_: None
res = []
def check(n, c, d=""):
    res.append(c); print(("PASS " if c else "FAIL ") + n + (f"  [{d}]" if d else ""))

ex = te.TradeExecutor(te.AccountConfig("Acc 1", "", "", "", "", "")); ex._running = False
fc = FakeClient(); ex.client = fc

# 1. trend entry sizing / stop / no TPs / persisted
sig = te.Signal(symbol="SOL/USDT", direction="LONG", entry=100.0, sl=94.0, tp1=0, tp2=0, tp3=0,
                atr=2.0, score=7.0, regime="TREND", stop_mult=3.0, trail_mult=5.0)
ok = ex._open_trade(sig)
t = ex.active_trades.get("SOL/USDT")
mk = [c for c in fc.calls if c[0] == "market"][0]
expected_qty = round(1000 * te.TREND_RISK_PCT / 0.06 / 100, 2)
check("trend trade opened", ok and t is not None and t.regime == "TREND")
check("qty = TREND_RISK_PCT risk / 6% stop", mk[2] == expected_qty, (mk[2], expected_qty))
check("SL = fill − 3×ATR", [c for c in fc.calls if c[0] == "sl"][0][2] == 94.0)
check("no TP limit orders", not [c for c in fc.calls if c[0] == "limit"])
check("state persisted", os.path.exists(ex._state_path("SOL/USDT", "LONG")))

# 2. trail: price to 120 → SL = 120 − 5×2 = 110
fc.pos_total = mk[2]; fc.calls.clear()
ex._trend_trail(t, 120.0)
check("chandelier moves SL to peak − 5 ATR", round(t.sl, 4) == 110.0, t.sl)
ex._trend_trail(t, 115.0)
check("SL never loosens on pullback", round(t.sl, 4) == 110.0, t.sl)
check("peak persisted", json.load(open(ex._state_path("SOL/USDT", "LONG")))["peak_price"] == 120.0)

# 3. _check_position routes TREND trades to the trail, not the 1R/TP1 logic
t.open_time = time.time() - 3600
fc_price = 125.0
fc.get_price = lambda s: fc_price
ex._check_position(t)
check("monitor trails TREND trade", round(t.sl, 4) == 115.0, t.sl)
check("TREND not timed out at 1h", "SOL/USDT" in ex.active_trades)

# 4. restart: state restored onto recovered position
class SyncClient(FakeClient):
    key = "k"
    def get_positions(self, symbol=None):
        return [{"symbol": "SOLUSDT", "holdSide": "long", "total": "1.25", "openPriceAvg": "100",
                 "leverage": "5"}]
    def _request(self, *a, **k): return [{"planType": "loss_plan", "triggerPrice": "115"}]
os.environ["BOT_MODE"] = "LONG"
ex2 = te.TradeExecutor.__new__(te.TradeExecutor)
ex2.label = "Acc 1"; ex2.client = SyncClient(); ex2.active_trades = {}; ex2.open_symbols = set()
ex2._sync_from_bitget()
r = ex2.active_trades.get("SOL/USDT")
check("recovered trade keeps TREND regime + trail", r and r.regime == "TREND" and r.trend_mult == 5.0
      and r.peak_price == 125.0 and r.tp1 == 0 and r.trail_callback_pct == 0, r and (r.regime, r.trend_mult, r.peak_price))

# 5. Block 3 exemption: TREND short allowed while a long is open elsewhere
class B3(FakeClient):
    def get_positions(self, symbol=None):
        return [{"symbol": "ETHUSDT", "holdSide": "long", "total": "1"}]
ex3 = te.TradeExecutor(te.AccountConfig("B", "", "", "", "", "")); ex3._running = False
ex3.client = B3(); ex3.client.key = "k"
called = []
ex3._open_trade = lambda s: called.append(s.regime) or True
ex3.on_signal(te.Signal(symbol="SOL/USDT", direction="SHORT", entry=100, sl=106, tp1=0, tp2=0, tp3=0,
                        atr=2, regime="TREND", stop_mult=3, trail_mult=5))
ex3.on_signal(te.Signal(symbol="SOL/USDT", direction="SHORT", entry=100, sl=102, tp1=99, tp2=96, tp3=96,
                        atr=1, regime="REVERSAL"))
check("TREND short passes Block 3; REVERSAL short still blocked", called == ["TREND"], called)

# 6. close drops state
ex.client = fc; fc.history = []
ex._handle_close(t)
check("state file removed on close", not os.path.exists(ex._state_path("SOL/USDT", "LONG")))

# 7. REVERSAL paper mode: logged as executed=0, no executor call
sc._ACCOUNTS = []
scanner = sc.Scanner()
calls = []
class Stub:
    label = "s"; active_trades = {}; close_callbacks = []
    def on_signal(self, s): calls.append(s); return True
scanner.executors = [Stub()]
sc.REVERSAL_MODE = "paper"
row = {"ts": "2026-12-13T00:00:00+00:00", "symbol": "SOLUSDT", "direction": "LONG", "entry": 100.0,
       "sl": 98.0, "tp": 104.5, "atr": 1.0, "ml_prob": 0.5, "score": 7.0, "outcome": None,
       "pnl_pct": None, "hold_min": None, "source": "REVERSAL"}
scanner._fire({"symbol": "SOLUSDT", "direction": "LONG", "entry": 100.0, "sl": 98.0, "tp": 104.5,
               "sl_pct": 0.02, "tp_pct": 0.045, "score": 7.0, "_db_row": row})
c = sqlite3.connect(sc.DB_PATH); rr = c.execute("SELECT executed, source FROM signals").fetchall(); c.close()
check("paper signal: no order, logged executed=0", not calls and rr == [(0.0, "REVERSAL")], (calls, rr))

# 8. TREND fire logs executed row linked to trade
class Stub2(Stub):
    def __init__(self): self.active_trades = {}; self.persisted = []
    def on_signal(self, s):
        self.active_trades[s.symbol] = te.ActiveTrade(symbol=s.symbol, direction=s.direction,
            entry_price=100.2, size_total=1, sl=s.sl, tp1=0, tp2=0, tp3=0, leverage=5, risk_usd=6,
            score=7, session="", confidence="", regime="TREND")
        return True
    def _persist(self, t): self.persisted.append(t.signal_id)
st = Stub2(); scanner.executors = [st]
sc._fire_trend(scanner, "SOLUSDT", "SOL/USDT", {"direction": "LONG", "price": 100.0, "atr": 2.0,
               "reason": "test", "trend": "up", "bar_ts": 1})
c = sqlite3.connect(sc.DB_PATH)
rr = c.execute("SELECT id, executed, entry, source FROM signals WHERE source='TREND'").fetchone(); c.close()
check("TREND signal logged with fill + linked + persisted",
      rr and rr[1] == 1.0 and rr[2] == 100.2 and st.active_trades["SOL/USDT"].signal_id == rr[0]
      and st.persisted == [rr[0]], rr)

print(f"\n{sum(res)}/{len(res)} passed"); sys.exit(0 if all(res) else 1)
