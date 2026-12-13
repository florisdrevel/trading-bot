"""
TREND strategy, extended history (Dec 2021 – Dec 2026, 44 coins) and
exit/pyramiding variants. All units of one position share one stop, as they
would on Bitget in one-way mode (one position per symbol, one SL order).

sim(): entry at the open of bar i0. Initial stop k×ATR. Chandelier trail
m×ATR(current) behind the best price. Optional pyramid: when price reaches
entry + a×ATR0, add `add_size` units (stop-order fill at that level or the
gap open, + slippage); the common stop becomes max(stop, add_px − k×ATR).
Optional tighten: once open profit ≥ x×ATR0, trail switches to m2×ATR.
Result in R of the BASE risk (k×ATR0 × 1 unit), net of fees.
"""
import os, glob, numpy as np, pandas as pd
from engine import resample, atr_ewm, ema, closed_align, TAKER, SLIP
D = os.path.dirname(os.path.abspath(__file__))

def load_full(sym):
    parts = [pd.read_pickle(f) for f in (f"{D}/data_early/{sym}_1H.pkl", f"{D}/data/{sym}_1H.pkl") if os.path.exists(f)]
    df = pd.concat(parts).sort_index()
    return df[~df.index.duplicated(keep="last")]

def sim(o, h, l, c, i0, s, atr1h, atr0, k, m, max_bars, pyr=None, tighten=None):
    entry = o[i0]; risk = k * atr0
    stop = entry - s * risk
    units = [(entry, 1.0)]; fees = (TAKER + SLIP) * entry
    peak = entry; added = 0; mult = m
    end = min(len(c), i0 + max_bars)
    for i in range(i0, end):
        if (s == 1 and l[i] <= stop) or (s == -1 and h[i] >= stop):
            px = stop if (s == 1 and o[i] > stop) or (s == -1 and o[i] < stop) else o[i]
            pnl = sum(q * s * (px - e) for e, q in units)
            fees += sum(q for _, q in units) * (TAKER + SLIP) * px
            return (pnl - fees) / risk, i - i0 + 1, sum(q for _, q in units)
        if pyr and added < len(pyr):
            a, q = pyr[added]
            lvl = entry + s * a * atr0
            if (s == 1 and h[i] >= lvl) or (s == -1 and l[i] <= lvl):
                px = max(o[i], lvl) if s == 1 else min(o[i], lvl)
                units.append((px, q)); fees += q * (TAKER + SLIP) * px; added += 1
                cand = px - s * k * atr1h[i]
                stop = max(stop, cand) if s == 1 else min(stop, cand)
        peak = max(peak, h[i]) if s == 1 else min(peak, l[i])
        if tighten and s * (peak - entry) >= tighten[0] * atr0:
            mult = tighten[1]
        cand = peak - s * mult * atr1h[i]
        stop = max(stop, cand) if s == 1 else min(stop, cand)
    i = end - 1
    pnl = sum(q * s * (c[i] - e) for e, q in units)
    fees += sum(q for _, q in units) * (TAKER + SLIP) * c[i]
    return (pnl - fees) / risk, end - i0, sum(q for _, q in units)

def trades_for(sym, N=40, k=3.0, m=5.0, max_days=30, variants=None):
    h1 = load_full(sym)
    if len(h1) < 3000: return []
    h4 = resample(h1, "4h"); atr4 = atr_ewm(h4, 14)
    hi_n = h4.h.rolling(N).max().shift(1); lo_n = h4.l.rolling(N).min().shift(1)
    up = h4.c > hi_n; dn = h4.c < lo_n
    tr_ok = np.sign(ema(h4.c, 50) - ema(h4.c, 200))
    dec4 = h4.index + pd.Timedelta("4h")
    o, h, l, c = (h1[x].values for x in "ohlc"); idx1 = h1.index
    atr1h = closed_align(atr4, "4h", idx1).values
    pos_of = np.searchsorted(idx1.values, dec4.values)
    out = []; busy = -1
    for j in range(210, len(h4)):
        s = 1 if up.iat[j] else (-1 if dn.iat[j] else 0)
        if s == 0 or tr_ok.iat[j] != s: continue
        i0 = pos_of[j]
        if i0 >= len(o) - 2 or i0 <= busy: continue
        a = atr4.iat[j]
        if not np.isfinite(a) or a <= 0: continue
        row = {"sym": sym, "direction": "LONG" if s == 1 else "SHORT", "entry_t": idx1[i0],
               "risk_pct": k * a / o[i0]}
        base_bars = None
        for name, kw in (variants or {"base": {}}).items():
            r, bars, q = sim(o, h, l, c, i0, s, atr1h, a, k, kw.get("m", m), 24 * max_days,
                             kw.get("pyr"), kw.get("tighten"))
            row[name] = r; row[name + "_bars"] = bars; row[name + "_q"] = q
            if base_bars is None: base_bars = bars
        row["exit_t"] = idx1[min(i0 + base_bars, len(idx1) - 1)]
        busy = i0 + base_bars
        out.append(row)
    return out

def portfolio(t, col, risk_pct, max_pos, start=1000.0):
    """Like engine.portfolio, but the trade's R comes from column `col` and its
    exit time from col+'_bars' (variants can exit at different times)."""
    t = t.sort_values("entry_t").reset_index(drop=True)
    ex_t = t.entry_t + pd.to_timedelta(t[col + "_bars"], unit="h")
    eq = start; open_ = []; curve = []; n = 0
    for i, row in t.iterrows():
        still = []
        for (et, sym, r, ru) in open_:
            if et <= row.entry_t: eq += r * ru; curve.append((et, eq))
            else: still.append((et, sym, r, ru))
        open_ = still
        if len(open_) >= max_pos or any(s == row.sym for _, s, _, _ in open_): continue
        open_.append((ex_t[i], row.sym, row[col], eq * risk_pct)); n += 1
    for (et, sym, r, ru) in sorted(open_):
        eq += r * ru; curve.append((et, eq))
    return n, pd.Series([e for _, e in curve], index=[x for x, _ in curve]).sort_index()

def curve_stats(curve, start=1000.0):
    curve = pd.concat([pd.Series([start], [curve.index[0] - pd.Timedelta(hours=1)]), curve])
    yrs = (curve.index[-1] - curve.index[0]).days / 365
    y = curve.resample("YE").last()
    yr = {d.year: round((y.iloc[i] / (y.iloc[i-1] if i else start) - 1) * 100) for i, d in enumerate(y.index)}
    m = curve.resample("ME").last().ffill().pct_change().dropna()
    return {"CAGR%": round(((curve.iloc[-1] / start) ** (1 / yrs) - 1) * 100, 1),
            "maxDD%": round((curve / curve.cummax() - 1).min() * 100, 1),
            "mSharpe": round(m.mean() / m.std() * np.sqrt(12), 2), "worst_m%": round(m.min() * 100, 1), "years%": yr}

# ── mark-to-market portfolio ─────────────────────────────────────────
def sim_path(o, h, l, c, i0, s, atr1h, atr0, k, m, max_bars):
    """Same exit as sim() without pyramiding, but returns the per-bar
    mark-to-market R path (net of entry fee) and the final net R."""
    entry = o[i0]; risk = k * atr0; stop = entry - s * risk
    fee0 = (TAKER + SLIP) * entry; peak = entry; path = []
    end = min(len(c), i0 + max_bars)
    for i in range(i0, end):
        if (s == 1 and l[i] <= stop) or (s == -1 and h[i] >= stop):
            px = stop if (s == 1 and o[i] > stop) or (s == -1 and o[i] < stop) else o[i]
            r = (s * (px - entry) - fee0 - (TAKER + SLIP) * px) / risk
            path.append(r); return np.array(path), r
        peak = max(peak, h[i]) if s == 1 else min(peak, l[i])
        cand = peak - s * m * atr1h[i]
        stop = max(stop, cand) if s == 1 else min(stop, cand)
        path.append((s * (c[i] - entry) - fee0) / risk)
    i = end - 1
    r = (s * (c[i] - entry) - fee0 - (TAKER + SLIP) * c[i]) / risk
    path[-1] = r; return np.array(path), r

_cache = {}
def _arrays(sym, k=3.0):
    if sym not in _cache:
        h1 = load_full(sym); h4 = resample(h1, "4h"); atr4 = atr_ewm(h4, 14)
        _cache[sym] = (h1.index, *(h1[x].values for x in "ohlc"),
                       closed_align(atr4, "4h", h1.index).values, atr4)
    return _cache[sym]

def portfolio_mtm(t, col, m, risk_pct, max_pos, k=3.0, max_days=30, start=1000.0):
    """Replays trades like portfolio(), then marks every open position to the
    hourly close. Returns the hourly equity curve."""
    t = t.sort_values("entry_t").reset_index(drop=True)
    ex_t = t.entry_t + pd.to_timedelta(t[col + "_bars"], unit="h")
    eq = start; open_ = []; taken = []
    for i, row in t.iterrows():
        still = []
        for (et, sym, r, ru, j) in open_:
            if et <= row.entry_t: eq += r * ru
            else: still.append((et, sym, r, ru, j))
        open_ = still
        if len(open_) >= max_pos or any(x[1] == row.sym for x in open_): continue
        ru = eq * risk_pct; open_.append((ex_t[i], row.sym, row[col], ru, i)); taken.append((i, ru))
    idx = pd.date_range(t.entry_t.min().floor("h"), (ex_t.max()).ceil("h"), freq="h")
    pnl = np.zeros(len(idx)); real = np.zeros(len(idx))
    for i, ru in taken:
        row = t.loc[i]; ix, o, h, l, c, atr1h, atr4 = _arrays(row.sym)
        i0 = ix.searchsorted(row.entry_t); s = 1 if row.direction == "LONG" else -1
        a0 = row.risk_pct * o[i0] / k
        path, r = sim_path(o, h, l, c, i0, s, atr1h, a0, k, m, 24 * max_days)
        p0 = idx.searchsorted(ix[i0]); n = min(len(path), len(idx) - p0)
        pnl[p0:p0 + n] += path[:n] * ru            # open P&L while held
        if p0 + n < len(idx): real[p0 + n] += r * ru   # realised from the next hour on
    curve = start + np.cumsum(real) + pnl
    return pd.Series(curve, index=idx)
