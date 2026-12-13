import numpy as np, pandas as pd
from engine import *
import bt_trend as T
rng = np.random.default_rng(7)
# 1) Random-entry control: same exits (k=3, m=5 chandelier), random direction/time.
rows = []
for sym in COINS:
    h1 = load(sym, "1H"); h4 = resample(h1, "4h"); atr4 = atr_ewm(h4, 14)
    a1 = closed_align(atr4, "4h", h1.index).values
    o, h, l, c = (h1[x].values for x in "ohlc")
    for i0 in rng.choice(np.arange(500, len(o) - 800), 60, replace=False):
        d = "LONG" if rng.random() < .5 else "SHORT"; s = 1 if d == "LONG" else -1
        a = a1[i0]
        if not np.isfinite(a): continue
        r = simulate_exit(o, h, l, c, i0, d, o[i0], o[i0] - s*3*a, 0, 0, mode="chandelier", max_bars=720, chandelier=5*a1)
        rows.append(r["r"])
print("RANDOM-ENTRY control (k3 m5):", stats(pd.Series(rows)))
# 2) Chosen config + neighbours, by year and direction
for N,k,m in [(40,3.0,5.0),(40,3.0,6.0),(40,3.0,7.0),(40,2.5,5.0),(30,3.0,5.0),(50,3.0,5.0)]:
    t = T.run(N,k,m,coin_trend=True,btc_filter=False)
    t["y"] = t.entry_t.dt.year
    print(f"\nN={N} k={k} m={m}: ALL", stats(t.r))
    for y,g in t.groupby("y"): print("  ", y, stats(g.r))
    for d,g in t.groupby("direction"): print("  ", d, stats(g.r))
