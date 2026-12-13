"""
Out-of-sample check of the TREND strategy on coins it was never tuned on, and
the position-cap / risk-per-trade grid for the 44-coin universe.

The TREND parameters (N=40, stop 3×ATR, trail 5×ATR, EMA50/200 filter) were
picked on the 20 coins in engine.COINS. This runs the same parameters on 24
other liquid Bitget perps.

Needs research/download.py (1h for the 20) first; downloads 1h for the 24.
Result (Dec 2023 – Dec 2026):
  tuned 20 coins:     1,305 trades, +0.152R, PF 1.32
  untuned 24 coins:   1,480 trades, +0.142R, PF 1.30
  44 coins, 12 positions, 0.5% risk: CAGR ~29%, max DD ~24%
"""
import numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
import download as d, engine as E, bt_trend as T

NEW = ["ALGOUSDT","ATOMUSDT","BCHUSDT","CFXUSDT","DOTUSDT","DYMUSDT","ENAUSDT","ETCUSDT",
       "FILUSDT","HBARUSDT","HYPEUSDT","JOEUSDT","ONDOUSDT","PEPEUSDT","RENDERUSDT","SEIUSDT",
       "STRKUSDT","TIAUSDT","TNSRUSDT","TRXUSDT","WIFUSDT","WLDUSDT","XLMUSDT","ZECUSDT"]

if __name__ == "__main__":
    with ThreadPoolExecutor(4) as ex:
        list(ex.map(lambda s: d.candles(s, "1H", 3 * 365 + 5), NEW))
        list(ex.map(d.funding, NEW))
    def run(coins):
        rows = []
        for s in coins:
            rows += T.signals_for(s, 40, 3.0, 5.0, coin_trend=True, btc_filter=False)
        return pd.DataFrame(rows)
    old, new = run(E.COINS), run(NEW)
    for lab, t in (("tuned 20", old), ("untuned 24", new)):
        print(E.stats(t.r, lab), {y: round(g.r.mean(), 3) for y, g in t.groupby(t.entry_t.dt.year)})
    print(new.groupby("sym").r.mean().round(2).sort_values().to_dict())
    allt = pd.concat([old, new]); rows = []
    for lab, t in (("20", old), ("44", allt)):
        for mp in (8, 12, 16):
            for rk in (0.005, 0.0075):
                taken, curve = E.portfolio(t, risk_pct=rk, max_pos=mp)
                cs = E.curve_stats(curve)
                m = curve.resample("ME").last().ffill().pct_change().dropna()
                rows.append({"coins": lab, "max_pos": mp, "risk%": rk * 100, "trades": len(taken),
                             "CAGR%": cs["CAGR%"], "maxDD%": cs["maxDD%"],
                             "monthly Sharpe": round(m.mean() / m.std() * np.sqrt(12), 2)})
    print(pd.DataFrame(rows).to_string(index=False))
