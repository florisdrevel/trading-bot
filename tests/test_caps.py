"""Offline checks for the TREND position cap and coin universe. Fake client."""
import os, sys, tempfile
os.environ["DATA_DIR"] = tempfile.mkdtemp(prefix="tc_")
for k in list(os.environ):
    if k.startswith(("BITGET_", "TELEGRAM_", "TREND_", "MAX_OPEN")): del os.environ[k]
sys.path.insert(0, sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")); sys.path.insert(0, os.path.dirname(__file__))
import trade_executor as te, orderflow_scanner as sc
from test_fixes_client import FakeClient
res = []
def check(n, c, d=""):
    res.append(c); print(("PASS " if c else "FAIL ") + n + (f"  [{d}]" if d else ""))

class N(FakeClient):
    key = "k"
    def __init__(self, n): super().__init__(); self.n = n
    def get_positions(self, symbol=None):
        return [{"symbol": f"C{i}USDT", "holdSide": "long", "total": "1"} for i in range(self.n)]
ex = te.TradeExecutor(te.AccountConfig("Acc 1", "", "", "", "", "")); ex._running = False
opened = []
ex._open_trade = lambda sig: opened.append(sig.regime) or True
def sig(regime):
    return te.Signal(symbol="SOL/USDT", direction="LONG", entry=100, sl=94, tp1=0, tp2=0, tp3=0,
                     atr=2, regime=regime, stop_mult=3, trail_mult=5)
ex.client = N(9)
check("TREND allowed with 9 open (cap 12)", ex.on_signal(sig("TREND")))
check("REVERSAL blocked with 9 open (cap 8)", not ex.on_signal(sig("TRENDING")))
ex.client = N(12)
check("TREND blocked at 12 open", not ex.on_signal(sig("TREND")))
check("defaults: 12 positions, 0.5% risk", te.TREND_MAX_POSITIONS == 12 and te.TREND_RISK_PCT == 0.005)
check("trend universe = 44 coins, no duplicates", len(sc.TREND_COINS) == 44 == len(set(sc.TREND_COINS)))
check("reversal universe unchanged (20)", len(sc.COINS) == 20)
check("trend trail default 8 ATR, stop 3 ATR, N 40", (sc.TREND_TRAIL_ATR, sc.TREND_STOP_ATR, sc.TREND_N) == (8.0, 3.0, 40))
check("ccxt format", sc._TREND_COINS[0] == "BTC/USDT" and all("/USDT" in c for c in sc._TREND_COINS))
print(f"{sum(res)}/{len(res)} passed")
sys.exit(0 if all(res) else 1)
