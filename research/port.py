import pandas as pd
from engine import *
import bt_trend as T
t = T.run(40, 3.0, 5.0, coin_trend=True, btc_filter=False)
t.to_pickle("trend_best.pkl")
print("avg hold (days):", round(t.bars.mean()/24,1), "| median stop %:", round(t.risk_pct.median()*100,2))
for mp in (5, 8, 10):
    for rk in (0.005, 0.01, 0.015):
        taken, curve = portfolio(t, risk_pct=rk, max_pos=mp)
        cs = curve_stats(curve)
        yrs = {y: round((g.iloc[-1]/g.iloc[0]-1)*100,1) for y, g in curve.groupby(curve.index.year)}
        print(f"max_pos={mp} risk={rk*100:.1f}% taken={len(taken)}", cs, yrs)
