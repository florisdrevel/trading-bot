"""
TREND over Dec 2021 – Dec 2026 (44 coins; ~20 have 2022 data), including the
2022 bear market. Needs download.py, bt_universe.py and download_early.py.

1. Trail width (× ATR) and max hold.  Avg R per trade, both periods:
     trail 5: +0.11 (2022-23 +0.04, 2024-26 +0.15)
     trail 8: +0.24 (2022-23 +0.19, 2024-26 +0.27)   ← new default
   Wider is better in both periods, both coin groups and both sides; a longer
   max hold than 30 days does not help.
2. Breakout length N × initial stop k with trail 8: every neighbour positive
   in both periods (avg R +0.19 to +0.27, monthly Sharpe 0.80–1.02).
3. Pyramiding (adding at +2/+3/+4 ATR) and a BTC 200-day filter: no better
   risk-adjusted; not used.
4. Portfolio marked to market hourly, 12 positions, trail 8:
     0.25% risk: CAGR ~25%, max DD −26%      0.50%: ~46%, −45%
     0.75%: ~63%, −59%.  Worst stretch Jun–Dec 2022, recovered Nov 2023.
   BTC buy-and-hold, same window: ~0%/yr, −68%.
"""
import glob, os, pandas as pd
from concurrent.futures import ProcessPoolExecutor
import bt_trend2 as T2
SYMS = sorted(os.path.basename(f)[:-7] for f in glob.glob(os.path.join(T2.D, "data", "*_1H.pkl")))
TRAILS = {f"m{m}": {"m": float(m)} for m in (5, 6, 7, 8, 10)}

def _trails(s): return T2.trades_for(s, variants=TRAILS)
def _nk(a):
    s, N, k = a; return [dict(r, N=N, k=k) for r in T2.trades_for(s, N=N, k=k, m=8.0)]
def _final(s): return T2.trades_for(s, m=8.0)

if __name__ == "__main__":
    pd.set_option("display.width", 250)
    with ProcessPoolExecutor(4) as ex:
        t = pd.DataFrame([r for rs in ex.map(_trails, SYMS) for r in rs]); t["yr"] = t.entry_t.dt.year
        print("avg R by entry year and trail:\n", t.groupby("yr")[list(TRAILS)].mean().round(3))
        g = pd.DataFrame([r for rs in ex.map(_nk, [(s, N, k) for N in (20, 40, 80) for k in (2.0, 3.0, 4.0) for s in SYMS]) for r in rs])
        print("avg R by N, k (trail 8):\n", g.groupby(["N", "k"]).base.mean().round(3).unstack())
        f = pd.DataFrame([r for rs in ex.map(_final, SYMS) for r in rs])
    for rk in (0.0025, 0.005, 0.0075):
        print(f"12 positions × {rk*100:.2f}% (mark-to-market):", T2.curve_stats(T2.portfolio_mtm(f, "base", 8.0, rk, 12)))
