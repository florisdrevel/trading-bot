"""Offline checks for the per-trade P&L in Telegram close messages (fake client,
no orders, no network). Run: python tests/test_pnl.py

The old code reported equity_now − equity_at_open as a trade's P&L, so a
closing trade was credited with every other position's gains meanwhile."""
import os, sys, time, threading
for k in list(os.environ):
    if k.startswith(("BITGET_", "TELEGRAM_")): del os.environ[k]
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import trade_executor as te
te.time.sleep = lambda *_: None
res = []
def check(n, c, d=""):
    res.append(c); print(("PASS " if c else "FAIL ") + n + (f"  [{d}]" if d else ""))

class Client:
    key = ""
    def __init__(self): self.history = []; self.price = 55.0
    def get_total_equity(self): return 87.07      # account rose from 85.20 via OTHER positions
    def get_position_history(self, s, start_ms): return self.history
    def get_price(self, s): return self.price

ex = te.TradeExecutor.__new__(te.TradeExecutor)   # no sync, no monitor thread
ex.label = "Account 1"; ex.client = Client(); ex.tracker = te.DailyTracker()
ex._lock = threading.Lock(); ex.active_trades = {}; ex.open_symbols = set()
msgs = []; ex.tg = lambda m, silent=False: msgs.append(m)

def trade(**kw):
    base = dict(symbol="SOL/USDT", direction="SHORT", entry_price=55.6, size_total=0.3, sl=56.6,
                tp1=54.6, tp2=53.6, tp3=0, leverage=5, risk_usd=0.30, score=7, session="LONDON",
                confidence="HIGH", entry_equity=85.20, open_time=time.time() - 6 * 3600)
    base.update(kw); return te.ActiveTrade(**base)
pnl_line = lambda m: next(l for l in m.split("\n") if l.startswith("P&L"))

# 1. Bitget history: this trade netted $0.21 while the account rose $1.87.
ex.client.history = [{"holdSide": "short", "ctime": str(int((time.time() - 6 * 3600) * 1000)),
                      "utime": str(int(time.time() * 1000)), "netProfit": "0.21", "closeAvgPrice": "54.85"}]
ex._handle_close(trade())
m = pnl_line(msgs[-1])
check("shows this trade's net P&L, not the account change", "$+0.21" in m and "1.87" not in m, m)
check("percentage labelled '% of wallet'", "% of wallet" in m, m)
check("not marked as estimate", "(estimate)" not in m, m)
check("wallet still shown", "Wallet: $87.07" in msgs[-1])
check("daily tally = sum of trade P&L", abs(ex.tracker.pnl_usd - 0.21) < 1e-9, ex.tracker.pnl_usd)

# 2. Another symbol/side or an older position in history is ignored → estimate.
ex.client.history = [{"holdSide": "long", "ctime": str(int(time.time() * 1000)),
                      "utime": str(int(time.time() * 1000)), "netProfit": "5"}]
ex._handle_close(trade())
m = pnl_line(msgs[-1])
exp = 0.3 * 0.6 - 2 * te.TAKER_FEE * 55.6 * 0.3
check("wrong-side history row ignored, estimate used and flagged", "(estimate)" in m and f"$+{exp:.2f}" in m, (round(exp, 4), m))

# 3. Estimate after TP1: half at tp1 54.6, rest at mark 55.0.
t = trade(tp1_hit=True); r = ex._estimate_close_result(t); q1 = t.size_tp1
exp = q1 * 1.0 + (0.3 - q1) * 0.6 - 2 * te.TAKER_FEE * 55.6 * 0.3
check("estimate counts the TP1 half at tp1", abs(r["net_pnl_usd"] - exp) < 1e-3, (r["net_pnl_usd"], exp))

# 4. A loss reads as a loss.
ex.client.history = [{"holdSide": "short", "ctime": str(int((time.time() - 3600) * 1000)),
                      "utime": str(int(time.time() * 1000)), "netProfit": "-0.31"}]
ex._handle_close(trade(open_time=time.time() - 3600))
check("loss shown as LOSS with its own amount", "LOSS" in msgs[-1] and "$-0.31" in pnl_line(msgs[-1]), pnl_line(msgs[-1]))

print(f"\n{sum(res)}/{len(res)} passed"); sys.exit(0 if all(res) else 1)
