"""
Trend-following breakout research (candidate replacement / addition).

Signal (on CLOSED 4h bars): close breaks the highest high (lowest low) of the
previous N 4h bars. Optional filters: coin trend (EMA50 vs EMA200 on 4h),
BTC daily regime (close vs EMA200). Entry at the next 1h open.
Stop: k × ATR(4h) initial, then a chandelier trail: m × ATR behind the
highest high (lowest low) since entry, evaluated on 1h bars. No profit target.

Parameters are chosen on the first 2 years (in-sample) and judged on the last
year (out-of-sample) only.
"""
import itertools, numpy as np, pandas as pd
from engine import *

def btc_daily_regime():
    b = resample(load("BTCUSDT", "1H"), "1D")
    return np.sign(b.c - ema(b.c, 200))           # +1 bull / -1 bear (closed daily bars)

def signals_for(sym, N, k, m, coin_trend=True, btc_filter=True, btc_reg=None,
                directions=("LONG", "SHORT"), max_days=30, fixed_atr=False):
    h1 = load(sym, "1H")
    if h1 is None or len(h1) < 3000:
        return []
    h4 = resample(h1, "4h")
    atr4 = atr_ewm(h4, 14)
    hi_n = h4.h.rolling(N).max().shift(1); lo_n = h4.l.rolling(N).min().shift(1)
    up = h4.c > hi_n; dn = h4.c < lo_n
    tr_ok = np.sign(ema(h4.c, 50) - ema(h4.c, 200))
    dec4 = h4.index + pd.Timedelta("4h")                    # decision time
    o, h, l, c = (h1[x].values for x in "ohlc")
    idx1 = h1.index
    atr_on_1h = closed_align(atr4, "4h", idx1).values       # ATR known at each 1h bar open
    reg = closed_align(btc_reg, "1D", dec4).values if btc_reg is not None else np.ones(len(h4))
    f = load_funding(sym)
    fund = {int(t.value): r for t, r in f.items()} if f is not None else None
    ts_ns = idx1.values.astype("int64")
    pos_of = np.searchsorted(idx1.values, dec4.values)       # first 1h bar at/after decision
    out = []; busy_until = -1
    for j in range(210, len(h4)):
        for d in directions:
            s = 1 if d == "LONG" else -1
            if not ((up.iat[j] if s == 1 else dn.iat[j])):
                continue
            if coin_trend and tr_ok.iat[j] != s: continue
            if btc_filter and reg[j] != s: continue
            i0 = pos_of[j]
            if i0 >= len(o) - 2 or i0 <= busy_until: continue
            a = atr4.iat[j]
            if not np.isfinite(a) or a <= 0: continue
            entry = o[i0]; sl = entry - s * k * a
            res = simulate_exit(o, h, l, c, i0, d, entry, sl, 0, 0, mode="chandelier",
                                max_bars=24 * max_days, funding=fund, ts=ts_ns,
                                chandelier=(np.full(len(o), m * a) if fixed_atr else m * atr_on_1h))
            if res is None: continue
            busy_until = i0 + res["bars"]
            out.append({"sym": sym, "direction": d, "entry_t": idx1[i0],
                        "exit_t": idx1[min(i0 + res["bars"], len(idx1) - 1)],
                        "r": res["r"], "bars": res["bars"], "risk_pct": res["risk_pct"]})
    return out

def run(N, k, m, **kw):
    reg = btc_daily_regime()
    rows = []
    for sym in COINS:
        rows += signals_for(sym, N, k, m, btc_reg=reg, **kw)
    return pd.DataFrame(rows)

if __name__ == "__main__":
    import sys
    split = None
    res = []
    grid = list(itertools.product([20, 40, 60], [2.0, 3.0], [3.0, 4.0, 5.0],
                                  [(True, True), (True, False), (False, False)]))
    for N, k, m, (ct, bf) in grid:
        t = run(N, k, m, coin_trend=ct, btc_filter=bf)
        if t.empty: continue
        if split is None:
            split = t.entry_t.max() - pd.Timedelta(days=365)
        ins = t[t.entry_t < split]; oos = t[t.entry_t >= split]
        si = stats(ins.r); so = stats(oos.r)
        res.append({"N": N, "k": k, "m": m, "coinTrend": ct, "btcFilter": bf,
                    "IS_n": si["n"], "IS_avgR": si.get("avgR"), "IS_PF": si.get("PF"),
                    "OOS_n": so["n"], "OOS_avgR": so.get("avgR"), "OOS_PF": so.get("PF"),
                    "OOS_win%": so.get("win%")})
        print(res[-1], flush=True)
    r = pd.DataFrame(res).sort_values("IS_avgR", ascending=False)
    r.to_csv("trend_grid.csv", index=False)
    pd.set_option("display.width", 220)
    print(r.to_string(index=False))
