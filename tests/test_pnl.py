"""Offline checks for the per-trade P&L in Telegram close messages. Fake client.

The live code on main reported equity_now − equity_at_open as the trade's P&L,
so a small win while other positions were in profit showed the whole account's
gain (the 5 'wins' for +$9.55 on an $87 wallet)."""
import os, sys, time, tempfile
os.environ["DATA_DIR"] = tempfile.mkdtemp(prefix="tp_")
for k in list(os.environ):
    if k.startswith(("BITGET_", "TELEGRAM_")): del os.environ[k]
sys.path.insert(0, sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")); sys.path.insert(0, os.path.dirname(__file__))
import trade_executor as te
from test_fixes_client import FakeClient
te.time.sleep = lambda *_: None
res = []
def check(n, c, d=""):
    res.append(c); print(("PASS " if c else "FAIL ") + n + (f"  [{d}]" if d else ""))

class Acct(FakeClient):
    equity = 87.07                     # account rose from 85.20 thanks to OTHER positions
    def get_total_equity(self): return self.equity
ex = te.TradeExecutor(te.AccountConfig("Account 1", "", "", "", "", "")); ex._running = False
fc = Acct(); ex.client = fc
msgs = []; ex.tg = lambda m, silent=False: msgs.append(m)

def trade(**kw):
    base = dict(symbol="SOL/USDT", direction="SHORT", entry_price=55.6, size_total=0.3, sl=56.6,
                tp1=54.6, tp2=53.6, tp3=0, leverage=5, risk_usd=0.30, score=7, session="LONDON",
                confidence="HIGH", entry_equity=85.20, open_time=time.time() - 6 * 3600)
    base.update(kw); return te.ActiveTrade(**base)

# 1. Bitget history says this trade netted $0.21; the account moved +$1.87 meanwhile.
fc.history = [{"holdSide": "short", "ctime": str(int((time.time() - 6 * 3600) * 1000)),
               "utime": str(int(time.time() * 1000)), "openAvgPrice": "55.6", "closeAvgPrice": "54.85",
               "openTotalPos": "0.3", "netProfit": "0.21", "openFee": "-0.01", "closeFee": "-0.01"}]
ex._handle_close(trade())
m = msgs[-1]
check("message shows this trade's net P&L, not the account change", "$+0.21" in m and "$+1.87" not in m, m.split("\n")[3])
check("percentage labelled as % of wallet", "% of wallet" in m)
check("not marked as estimate", "(estimate)" not in m)
check("daily tally = sum of trade P&L", abs(ex.tracker.pnl_usd - 0.21) < 1e-9, ex.tracker.pnl_usd)

# 2. No history: estimate from mark price, flagged. Short 0.3 @55.6, mark 55.0.
fc.history = []; fc.get_price = lambda s: 55.0
ex._handle_close(trade())
m = msgs[-1]
exp = 0.3 * 0.6 - 2 * te.TAKER_FEE * 55.6 * 0.3
check("estimate flagged in message", "(estimate)" in m)
check("estimate = price move − fees", f"${exp:+.2f}".replace("$+", "$+") in m or f"$+{exp:.2f}" in m, (round(exp, 4), m.split("\n")[3]))

# 3. Estimate after TP1: half closed at tp1 54.6, rest at mark 55.0.
t = trade(tp1_hit=True)
r = ex._estimate_close_result(t)
q1 = t.size_tp1
exp = q1 * (55.6 - 54.6) + (0.3 - q1) * (55.6 - 55.0) - 2 * te.TAKER_FEE * 55.6 * 0.3
check("estimate counts the TP1 partial at tp1", abs(r["net_pnl_usd"] - exp) < 1e-3, (r["net_pnl_usd"], exp))

print(f"\n{sum(res)}/{len(res)} passed"); sys.exit(0 if all(res) else 1)
