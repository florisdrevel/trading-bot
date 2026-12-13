"""
Replay of the live REVERSAL path (orderflow_scanner.Scanner.check) on 5m data.

Replicated gates: BTC 1h bias + extension (vol-regime scaled) + RSI, coin 5m
RSI, 5m volume spike (vol-regime scaled), 5m rejection wick, funding, 60-min
cooldown. 1m momentum is approximated by requiring the signal 5m candle to
close in the trade direction (switchable).
NOT replicable (no historical data exists): order-book imbalance (G1) and
large-trade count (G4). Those can only remove trades, so this is the superset
of what the live bot could have taken.
"""
import sys, numpy as np, pandas as pd
from engine import *

def btc_context():
    b = load("BTCUSDT", "1H")
    c = b.c
    e20 = ema(c, 20)
    rsi = rsi_sma(c, 14)
    dist = (c - e20) / e20
    # Yang-Zhang daily vol on last 24 1h bars (bot's get_vol_regime)
    lo_c = np.log(b.c / b.o); lc_o = np.log(b.o / b.c.shift(1))
    rs = np.log(b.h / b.c) * np.log(b.h / b.o) + np.log(b.l / b.c) * np.log(b.l / b.o)
    n = 24
    var_oc = (lo_c ** 2).rolling(n).sum() / (n - 1)
    var_co = (lc_o ** 2).rolling(n - 1).sum() / (n - 2)
    rsm = rs.rolling(n).mean()
    k = 0.34 / (1.34 + (n + 1) / (n - 1))
    yz = var_co + k * var_oc + (1 - k) * rsm
    daily = np.sqrt(yz.clip(lower=0) * 8760) / np.sqrt(365)
    regime = pd.cut(daily, [-1, 0.015, 0.035, 0.060, 99], labels=[0, 1, 2, 3]).astype(float)
    ctx = pd.DataFrame({"rsi": rsi, "dist": dist, "regime": regime})
    return ctx

EXT = {0: 0.70, 1: 1.00, 2: 1.50, 3: 2.50}
VSM = {0: 0.80, 1: 1.00, 2: 1.30, 3: 1.60}

def swing_target(h15, l15, direction, upto, entry, risk, atr):
    """Bot's find_swing_levels (N=3, lookback 24, closed 15m bars) + rules of
    get_structure_tp: use the opposing swing if 2R ≤ dist ≤ 8·ATR, else ATR."""
    N = 3; hs = h15[max(0, upto - 30):upto]; ls = l15[max(0, upto - 30):upto]
    m = len(hs)
    for i in range(m - 1 - N, max(N, m - 24) - 1, -1):
        if direction == "LONG" and hs[i] == hs[i - N:i + N + 1].max():
            t = hs[i]
            if t > entry and 2 * risk <= t - entry <= 8 * atr:
                return t
            break
        if direction == "SHORT" and ls[i] == ls[i - N:i + N + 1].min():
            t = ls[i]
            if t < entry and 2 * risk <= entry - t <= 8 * atr:
                return t
            break
    tp_pct = max(0.016, 3.0 * atr / entry)
    return entry * (1 + tp_pct) if direction == "LONG" else entry * (1 - tp_pct)

def run(direction, momentum_proxy=True, exit_modes=("old", "executor"),
        htf=True, coin_gates=True):
    ctx = btc_context()
    out = []
    for sym in COINS:
        df = load(sym, "5m")
        if df is None or len(df) < 1000:
            continue
        dec = df.index + pd.Timedelta("5m")          # decision time = bar close
        cx = closed_align(ctx.rsi, "1h", dec).values
        dx = closed_align(ctx.dist, "1h", dec).values
        rg = closed_align(ctx.regime, "1h", dec).fillna(1).values
        f = load_funding(sym)
        fr = f.reindex(dec, method="ffill").fillna(0).values if f is not None else np.zeros(len(df))
        d15 = resample(df, "15min")
        atr15 = closed_align(atr_sma(d15), "15min", dec).values
        h15, l15 = d15.h.values, d15.l.values
        # index of first 15m bar NOT yet closed at each decision time
        pos15 = np.searchsorted(d15.index.values + np.timedelta64(15, "m"), dec.values, side="right")

        o, h, l, c, v = (df[k].values for k in "ohlcv")
        rsi5 = rsi_sma(df.c, 14).values
        vavg = df.v.rolling(20).mean().shift(1).values
        vs = v / vavg
        rng = h - l
        with np.errstate(invalid="ignore", divide="ignore"):
            lw = np.where(rng > 0, (np.minimum(o, c) - l) / rng, 0)
            uw = np.where(rng > 0, (h - np.maximum(o, c)) / rng, 0)
        ext = np.vectorize(EXT.get)(rg) * 0.015
        vsm = np.vectorize(VSM.get)(rg) * 1.5

        if direction == "LONG":
            g_htf = (dx < -0.003) & (np.abs(dx) >= ext) & (cx < 35)
            g_coin = (rsi5 < 40) & (vs >= vsm) & (lw >= 0.3) & (fr <= 0.0003)
            g_mom = c > o
        else:
            g_htf = (dx > 0.003) & (np.abs(dx) >= ext) & (cx > 65)
            g_coin = (rsi5 > 60) & (vs >= vsm) & (uw >= 0.3) & (fr >= -0.0002)
            g_mom = c < o
        sig = np.ones(len(df), bool)
        if htf: sig &= g_htf
        if coin_gates: sig &= g_coin
        if momentum_proxy: sig &= g_mom
        idx = np.flatnonzero(sig[:-1])
        ts_ns = df.index.values.astype("int64")
        fund = ({int(t.value): r for t, r in f.items()} if f is not None else None)
        last = -10**9
        for t in idx:
            if t - last < 12:                       # 60-min cooldown
                continue
            i0 = t + 1; entry = o[i0]
            a = atr15[t]
            if not np.isfinite(a) or a <= 0:
                continue
            sl_pct = min(0.02, max(0.008, 1.5 * a / entry))
            s = 1 if direction == "LONG" else -1
            sl = entry * (1 - s * sl_pct); risk = entry * sl_pct
            tp2 = swing_target(h15, l15, direction, pos15[t], entry, risk, a)
            tp1 = entry + s * risk
            last = t
            row = {"sym": sym, "entry_t": df.index[i0], "direction": direction,
                   "sl_pct": sl_pct, "tp2_R": abs(tp2 - entry) / risk}
            for m in exit_modes:
                res = simulate_exit(o, h, l, c, i0, direction, entry, sl, tp1, tp2,
                                    mode=m, max_bars=576, funding=fund, ts=ts_ns)
                row[f"r_{m}"] = res["r"]
                row[f"g_{m}"] = res["gross_r"]
                row[f"exit_{m}"] = res["exit"]
                row[f"bars_{m}"] = res["bars"]
            row["exit_t"] = df.index[min(i0 + row[f"bars_{exit_modes[-1]}"], len(df) - 1)]
            out.append(row)
    return pd.DataFrame(out)

if __name__ == "__main__":
    pd.set_option("display.width", 200)
    for d in ("LONG", "SHORT"):
        t = run(d)
        print(f"\n=== REVERSAL {d}: {len(t)} signals (before OB/large-trade gates) ===")
        if len(t):
            for m in ("old", "executor"):
                print(stats(t[f"r_{m}"], f"{d} exits={m}"))
            print("signals per month:", round(len(t) / 12, 1),
                  "| median stop %:", round(t.sl_pct.median() * 100, 2),
                  "| median target R:", round(t.tp2_R.median(), 2))
            t.to_pickle(f"rev_{d}.pkl")
