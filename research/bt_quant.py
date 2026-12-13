"""
Vectorised replay of the live QUANT thread (_q_score) on 3 years of 1h data.
4h and daily bars are resampled from 1h; every value is taken from CLOSED bars
(the post-fix behaviour). Entry at the next 1h open; exits simulated on 1h bars.
"""
import numpy as np, pandas as pd
from engine import *

def enrich(df):
    c, h, l, v = df.c, df.h, df.l, df.v
    out = pd.DataFrame(index=df.index)
    out["c"] = c
    out["ema20"], out["ema50"], out["ema200"] = ema(c, 20), ema(c, 50), ema(c, 200)
    d = c.diff()
    g = d.clip(lower=0).ewm(com=13, adjust=False).mean()
    lo = (-d.clip(upper=0)).ewm(com=13, adjust=False).mean()
    out["rsi"] = 100 - 100 / (1 + g / lo.replace(0, np.nan))
    out["atr"] = atr_ewm(df, 14)
    m = ema(c, 12) - ema(c, 26); s = ema(m, 9)
    out["macd"], out["macd_s"], out["macd_h"] = m, s, m - s
    r = out.rsi; rmin = r.rolling(14).min(); rmax = r.rolling(14).max()
    out["stoch_k"] = ((r - rmin) / (rmax - rmin).replace(0, np.nan) * 100).rolling(3).mean()
    mid = c.rolling(20).mean(); sd = c.rolling(20).std()
    up, dn = mid + 2 * sd, mid - 2 * sd
    out["bb_pct"] = (c - dn) / (up - dn).replace(0, np.nan)
    out["vol_ratio"] = v / v.rolling(20).mean().replace(0, np.nan)
    obv = (np.sign(c.diff()).fillna(0) * v).cumsum()
    out["obv"], out["obv_ema"] = obv, ema(obv, 20)
    upm, dnm = h.diff(), -l.diff()
    pdm = pd.Series(np.where((upm > dnm) & (upm > 0), upm, 0.0), index=df.index)
    ndm = pd.Series(np.where((dnm > upm) & (dnm > 0), dnm, 0.0), index=df.index)
    a = out.atr
    pdi = 100 * pdm.ewm(com=13, adjust=False).mean() / a
    ndi = 100 * ndm.ewm(com=13, adjust=False).mean() / a
    dx = 100 * (pdi - ndi).abs() / (pdi + ndi).replace(0, np.nan)
    out["adx"], out["dmp"], out["dmn"] = dx.ewm(com=13, adjust=False).mean(), pdi, ndi
    kmid = ema(c, 20); katr = atr_ewm(df, 20)
    out["sq_on"] = (up < kmid + 1.5 * katr) & (dn > kmid - 1.5 * katr)
    o = df.o
    out["bear_engulf"] = (o.shift(1) < c.shift(1)) & (o > c) & (o > c.shift(1)) & (c < o.shift(1))
    out["bull_engulf"] = (o.shift(1) > c.shift(1)) & (o < c) & (o < c.shift(1)) & (c > o.shift(1))
    return out

def htf_bias_series():
    """_q_get_htf_bias on BTC 4h (last 60 closed bars), per 4h bar."""
    b4 = resample(load("BTCUSDT", "1H"), "4h")
    H, L = b4.h.values, b4.l.values
    res = []
    for t in range(len(b4)):
        hs, ls = H[max(0, t - 59):t + 1], L[max(0, t - 59):t + 1]
        sh = [hs[i] for i in range(3, len(hs) - 1) if hs[i] > hs[i-1] and hs[i] > hs[i-2] and hs[i] > hs[i+1]]
        sl = [ls[i] for i in range(3, len(ls) - 1) if ls[i] < ls[i-1] and ls[i] < ls[i-2] and ls[i] < ls[i+1]]
        if len(sh) < 2 or len(sl) < 2:
            res.append(0); continue
        sh, sl = sh[-3:], sl[-3:]
        hh = all(sh[i] > sh[i-1] for i in range(1, len(sh))); hl = all(sl[i] > sl[i-1] for i in range(1, len(sl)))
        lh = all(sh[i] < sh[i-1] for i in range(1, len(sh))); ll = all(sl[i] < sl[i-1] for i in range(1, len(sl)))
        res.append(1 if (hh and hl) else -1 if (lh and ll) else 1 if (hh or hl) else -1 if (lh or ll) else 0)
    return pd.Series(res, index=b4.index)

def score_frame(df1h):
    e1 = enrich(df1h)
    e4 = enrich(resample(df1h, "4h")); ed = enrich(resample(df1h, "1D"))
    dec = df1h.index + pd.Timedelta("1h")
    r4 = {k: closed_align(e4[k], "4h", dec).values for k in ("ema200", "rsi", "macd_h")}
    rd = closed_align(ed["ema50"], "1D", dec).values
    price = df1h.c.values      # ≈ next open (live price at decision)
    L = np.zeros(len(df1h)); S = np.zeros(len(df1h)); Lc = np.zeros(len(df1h)); Sc = np.zeros(len(df1h))
    def add(cond_l, cond_s, pts, conf=True):
        nonlocal L, S, Lc, Sc
        cl = np.nan_to_num(cond_l).astype(bool); cs = np.nan_to_num(cond_s).astype(bool)
        L += pts * cl; S += pts * cs
        if conf: Lc += cl; Sc += cs
    v = lambda k: e1[k].values
    gt = lambda a, b: np.where(np.isfinite(a) & (a > 0), price > a, False)
    lt = lambda a, b: np.where(np.isfinite(a) & (a > 0), price <= a, False)
    add(gt(v("ema200"), 0), lt(v("ema200"), 0), 0.8, False)
    add(gt(r4["ema200"], 0), lt(r4["ema200"], 0), 1.4, False)
    add(gt(rd, 0), lt(rd, 0), 1.6, False)
    add(v("ema20") > v("ema50"), v("ema20") <= v("ema50"), 0.5, False)
    r1 = np.nan_to_num(v("rsi"), nan=50); r4r = np.nan_to_num(r4["rsi"], nan=50)
    add((r1 > 50) & (r4r > 50), (r1 < 50) & (r4r < 50), 0.8)
    add(r1 < 38, (r1 > 62) & ~(r1 < 38), 0.5)
    mh1, mc1, ms1 = np.nan_to_num(v("macd_h")), np.nan_to_num(v("macd")), np.nan_to_num(v("macd_s"))
    add((mh1 > 0) & (mc1 > ms1), (mh1 < 0) & (mc1 < ms1), 0.7)
    mh4 = np.nan_to_num(r4["macd_h"])
    add(mh4 > 0, mh4 < 0, 0.4)
    sk = np.nan_to_num(v("stoch_k"), nan=50); skp = np.r_[50, sk[:-1]]
    mid = (sk > 20) & (sk < 80)
    add(mid & (sk > skp), mid & ~(sk > skp), 0.6)
    vr = np.nan_to_num(v("vol_ratio"), nan=1)
    add(vr > 1.4, vr > 1.4, 0.4)
    ob, obe = v("obv"), v("obv_ema")
    add((obe != 0) & (ob > obe), (obe != 0) & ~(ob > obe), 0.7)
    adx = np.nan_to_num(v("adx")); dmp = np.nan_to_num(v("dmp")); dmn = np.nan_to_num(v("dmn"))
    add((adx > 20) & (dmp > dmn), (adx > 20) & ~(dmp > dmn), 0.6)
    bb = np.nan_to_num(v("bb_pct"), nan=0.5)
    add(bb < 0.2, bb > 0.8, 0.6)
    sq = e1.sq_on.values.astype(bool); rel = ~sq & np.r_[False, sq[:-1]]
    add(rel & (mh1 > 0), rel & ~(mh1 > 0), 1.2)
    add(e1.bull_engulf.values, e1.bear_engulf.values, 0.5)
    direction = np.where(L >= S, 1, -1)
    raw = np.where(direction == 1, L, S); conf = np.where(direction == 1, Lc, Sc)
    score = np.minimum(raw / 11.9 * 10, 10)
    return e1, direction, score, conf, dec

def fractals(arr, n=2, hi=True):
    out = []
    for i in range(n, len(arr) - n):
        w = arr[i]
        if hi and all(w > arr[i-j] for j in range(1, n+1)) and all(w > arr[i+j] for j in range(1, n+1)): out.append(w)
        if not hi and all(w < arr[i-j] for j in range(1, n+1)) and all(w < arr[i+j] for j in range(1, n+1)): out.append(w)
    return sorted(set(out))

def run(min_score=6.5, exit_modes=("old", "executor"), long_only_neutral=True, days=None):
    bias = htf_bias_series()
    out = []
    for sym in COINS:
        df = load(sym, "1H")
        if df is None or len(df) < 500:
            continue
        if days:
            df = df[df.index >= df.index[-1] - pd.Timedelta(days=days)]
        e1, dirn, score, conf, dec = score_frame(df)
        bz = closed_align(bias, "4h", dec).fillna(0).values
        o, h, l, c = (df[k].values for k in "ohlc")
        atr = e1.atr.values
        f = load_funding(sym)
        fund = {int(t.value): r for t, r in f.items()} if f is not None else None
        ts_ns = df.index.values.astype("int64")
        last = -10**9
        for t in range(250, len(df) - 1):
            if conf[t] < 2 or score[t] < min_score:
                continue
            d = dirn[t]
            if d == 1 and bz[t] == -1: continue
            if d == -1 and bz[t] != -1: continue          # shorts need SHORT bias
            if t - last < 4: continue                     # 4h cooldown
            c1, c2, c3 = c[t], c[t-1], c[t-2]
            if d == 1 and not (c1 > c2 or c2 > c3): continue
            if d == -1 and not (c1 < c2 or c2 < c3): continue
            # sweep bonus
            sc = score[t]
            rh, rl = h[t-15:t].max(), l[t-15:t].min()
            if d == 1 and l[t] < rl and c[t] > rl and (rl - l[t]) / rl * 100 > 0.05: sc = min(sc + 1.2, 10)
            if d == -1 and h[t] > rh and c[t] < rh and (h[t] - rh) / rh * 100 > 0.05: sc = min(sc + 1.2, 10)
            i0 = t + 1; entry = o[i0]
            a = atr[t] if atr[t] > 0 else entry * 0.012
            if d == 1:
                sl = max(entry - 1.5 * a, entry * 0.98); risk = entry - sl
                tp2 = entry + 3.5 * a
                for x in [x for x in fractals(h[max(0, t-99):t+1], hi=True) if x > entry * 1.003]:
                    if (x - entry) / risk >= 1.5: tp2 = x; break
            else:
                sl = min(entry + 1.5 * a, entry * 1.02); risk = sl - entry
                tp2 = entry - 3.5 * a
                for x in sorted([x for x in fractals(l[max(0, t-99):t+1], hi=False) if x < entry * 0.997], reverse=True):
                    if (entry - x) / risk >= 1.5: tp2 = x; break
            if risk <= 0 or abs(tp2 - entry) / risk < 2.0:
                continue
            last = t
            direction = "LONG" if d == 1 else "SHORT"
            row = {"sym": sym, "entry_t": df.index[i0], "direction": direction, "score": sc,
                   "sl_pct": risk / entry, "tp2_R": abs(tp2 - entry) / risk}
            for m in exit_modes:
                tp1 = entry + d * risk if m == "executor" else entry + d * a   # old: 1 ATR
                res = simulate_exit(o, h, l, c, i0, direction, entry, sl, tp1, tp2,
                                    mode=m, max_bars=48, funding=fund, ts=ts_ns)
                row[f"r_{m}"] = res["r"]; row[f"exit_{m}"] = res["exit"]; row[f"bars_{m}"] = res["bars"]
            row["exit_t"] = df.index[min(i0 + row[f"bars_{exit_modes[-1]}"], len(df) - 1)]
            out.append(row)
    return pd.DataFrame(out)

if __name__ == "__main__":
    t = run()
    t.to_pickle("quant.pkl")
    for d in ("LONG", "SHORT"):
        x = t[t.direction == d]
        print(f"\n=== QUANT {d}: {len(x)} trades over ~3y ===")
        for m in ("old", "executor"):
            print(stats(x[f"r_{m}"], f"{d} exits={m}"))
    t["year"] = t.entry_t.dt.year
    print("\nby year (executor exits):")
    for y, g in t.groupby("year"):
        print(y, stats(g.r_executor, str(y)))
