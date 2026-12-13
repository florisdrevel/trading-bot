"""
Backtest engine: data loading, indicators matching the bot's own formulas,
and an exit simulator that mirrors trade_executor.py.

Conventions
- Signals are evaluated on CLOSED bars; entry at the NEXT bar's open + slippage.
- Exits are simulated bar by bar. If a bar touches both the stop and a target,
  the stop is assumed to fill first (conservative).
- Costs: taker 0.06%/side for market entries and stop exits, maker 0.02% for
  limit take-profits, 0.03% slippage on market fills, funding every 8h from
  Bitget history.
- Results are expressed in R (multiples of the initial risk) so strategies
  with different stop widths compare fairly.
"""
import os, numpy as np, pandas as pd

D = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
COINS = ["BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT","XRPUSDT","ADAUSDT","AVAXUSDT","LINKUSDT",
         "DOGEUSDT","LTCUSDT","ARBUSDT","OPUSDT","INJUSDT","SUIUSDT","NEARUSDT","APTUSDT",
         "FETUSDT","UNIUSDT","AAVEUSDT","TAOUSDT"]
TAKER, MAKER, SLIP = 0.0006, 0.0002, 0.0003

def load(sym, gran):
    fn = os.path.join(D, f"{sym}_{gran}.pkl")
    return pd.read_pickle(fn) if os.path.exists(fn) else None

def load_funding(sym):
    fn = os.path.join(D, f"{sym}_funding.pkl")
    return pd.read_pickle(fn)["rate"] if os.path.exists(fn) else None

def resample(df, rule):
    """Resample OHLCV; label each bar by its OPEN time (like the exchange)."""
    return df.resample(rule, label="left", closed="left").agg(
        {"o": "first", "h": "max", "l": "min", "c": "last", "v": "sum"}).dropna()

# ── indicators (same formulas as the bot) ───────────────────────────
def rsi_sma(c, n=14):
    """Bot's scanner RSI: simple averages of the last n gains/losses."""
    d = c.diff()
    g = d.clip(lower=0).rolling(n).mean(); l = (-d.clip(upper=0)).rolling(n).mean()
    r = 100 - 100 / (1 + g / l)
    return r.where(l > 0, 50.0)

def atr_sma(df, n=14):
    pc = df.c.shift(1)
    tr = np.maximum(df.h - df.l, np.maximum((df.h - pc).abs(), (df.l - pc).abs()))
    return tr.rolling(n).mean()

def ema(s, n):
    return s.ewm(span=n, adjust=False).mean()

def atr_ewm(df, n=14):
    pc = df.c.shift(1)
    tr = np.maximum(df.h - df.l, np.maximum((df.h - pc).abs(), (df.l - pc).abs()))
    return tr.ewm(com=n - 1, adjust=False).mean()

def closed_align(src: pd.Series, src_rule: str, target_index):
    """Value of `src` as of the last CLOSED src bar at each target timestamp.
    A src bar labelled t (open time) closes at t + src_rule."""
    s = src.copy(); s.index = s.index + pd.Timedelta(src_rule)
    return s.reindex(target_index, method="ffill")

# ── exit simulator mirroring trade_executor (post-fix) ──────────────
def simulate_exit(o, h, l, c, i0, direction, entry, sl, tp1, tp2,
                  mode="executor", max_bars=576, trail_R=1.0,
                  funding=None, ts=None, chandelier=None):
    """
    o,h,l,c: numpy arrays. Entry happens at the OPEN of bar i0 at `entry`.
    mode:
      "executor"   – 50% limit at tp1 (1R), SL→BE and trail trail_R·R behind the
                     peak once +1R, other 50% limit at tp2 (or trail).
      "old"        – pre-fix live behaviour: 50% at tp1, runner only on a
                     1–3% trail (0.6× TP1 dist), no tp2 order.
      "fixed"      – 100% at tp2 or sl, nothing else.
      "chandelier" – trend mode: no TP; stop trails `chandelier` array
                     (precomputed ATR multiple) behind the highest high.
    Returns dict(r=net R multiple, bars=held, exit=reason)
    """
    s = 1 if direction == "LONG" else -1
    risk = abs(entry - sl)
    if risk <= 0:
        return None
    n = len(c)
    stop = sl
    half_done = False
    realised = 0.0          # in price units × fraction
    fees = TAKER + SLIP     # entry
    peak = entry
    if mode == "old":
        tp1_pct = abs(tp1 - entry) / entry * 100
        trail_pct = max(1.0, min(3.0, tp1_pct * 0.6)) / 100
    else:
        trail_pct = None
    armed = False
    frac = 1.0
    end = min(n, i0 + max_bars)
    fund_cost = 0.0
    for i in range(i0, end):
        hi, lo = h[i], l[i]
        # 1) stop first (conservative)
        if (s == 1 and lo <= stop) or (s == -1 and hi >= stop):
            px = stop if (s == 1 and o[i] > stop) or (s == -1 and o[i] < stop) else o[i]  # gap through
            realised += frac * s * (px - entry)
            fees += frac * (TAKER + SLIP)
            return _res(realised, fees, entry, risk, i - i0 + 1, "stop", fund_cost)
        # 2) targets
        if mode in ("executor", "old") and not half_done:
            if (s == 1 and hi >= tp1) or (s == -1 and lo <= tp1):
                realised += 0.5 * s * (tp1 - entry); fees += 0.5 * MAKER
                frac = 0.5; half_done = True
                if s == 1: stop = max(stop, entry)
                else:      stop = min(stop, entry)
                armed = True
        if mode in ("executor", "fixed") and tp2 and ((s == 1 and hi >= tp2) or (s == -1 and lo <= tp2)):
            realised += frac * s * (tp2 - entry); fees += frac * MAKER
            return _res(realised, fees, entry, risk, i - i0 + 1, "tp2", fund_cost)
        # 3) update peak / trail (applies from next bar)
        if s == 1: peak = max(peak, hi)
        else:      peak = min(peak, lo)
        if mode == "executor":
            if not armed and s * (peak - entry) >= risk:
                armed = True
            if armed:
                cand = peak - s * trail_R * risk
                stop = max(stop, cand) if s == 1 else min(stop, cand)
        elif mode == "old":
            if not armed and s * (peak - entry) / entry >= trail_pct:
                armed = True
            if armed:
                cand = peak * (1 - s * trail_pct)
                stop = max(stop, cand) if s == 1 else min(stop, cand)
        elif mode == "chandelier":
            cand = peak - s * chandelier[i]
            stop = max(stop, cand) if s == 1 else min(stop, cand)
        # funding: longs pay positive funding, shorts receive it
        if funding is not None and ts is not None:
            f = funding.get(ts[i], 0.0) if hasattr(funding, "get") else 0.0
            if f:
                fund_cost += frac * s * f * c[i]
    i = end - 1
    realised += frac * s * (c[i] - entry); fees += frac * (TAKER + SLIP)
    return _res(realised, fees, entry, risk, end - i0, "timeout", fund_cost)

def _res(realised, fees, entry, risk, bars, why, fund_cost=0.0):
    net = realised - fees * entry - fund_cost
    return {"r": net / risk, "gross_r": realised / risk, "bars": bars, "exit": why,
            "risk_pct": risk / entry}

# ── portfolio replay ────────────────────────────────────────────────
def portfolio(trades: pd.DataFrame, risk_pct=0.01, max_pos=5, start=1000.0):
    """trades: columns entry_t, exit_t, sym, r, direction. Replays them in time
    order with a position cap and one position per symbol, compounding."""
    trades = trades.sort_values("entry_t").reset_index(drop=True)
    eq = start; open_ = []; taken = []; curve = []
    for _, t in trades.iterrows():
        # close finished trades
        still = []
        for (et, sym, r, risk_usd) in open_:
            if et <= t.entry_t:
                eq += r * risk_usd; curve.append((et, eq))
            else:
                still.append((et, sym, r, risk_usd))
        open_ = still
        if len(open_) >= max_pos or any(s == t.sym for _, s, _, _ in open_):
            continue
        open_.append((t.exit_t, t.sym, t.r, eq * risk_pct))
        taken.append(t)
    for (et, sym, r, risk_usd) in sorted(open_):
        eq += r * risk_usd; curve.append((et, eq))
    curve = pd.Series([e for _, e in curve], index=[t for t, _ in curve]).sort_index()
    return pd.DataFrame(taken), curve

def stats(rs: pd.Series, label=""):
    rs = pd.Series(rs).dropna()
    if len(rs) == 0:
        return {"label": label, "n": 0}
    w = rs[rs > 0]; lo = rs[rs <= 0]
    pf = w.sum() / -lo.sum() if lo.sum() < 0 else np.inf
    return {"label": label, "n": len(rs), "win%": round(len(w) / len(rs) * 100, 1),
            "avgR": round(rs.mean(), 3), "medR": round(rs.median(), 2),
            "PF": round(pf, 2), "sumR": round(rs.sum(), 1)}

def curve_stats(curve: pd.Series, start=1000.0):
    if curve.empty:
        return {}
    peak = curve.cummax(); dd = (curve / peak - 1).min()
    days = max((curve.index[-1] - curve.index[0]).days, 1)
    ret = curve.iloc[-1] / start - 1
    cagr = (curve.iloc[-1] / start) ** (365 / days) - 1
    return {"return%": round(ret * 100, 1), "CAGR%": round(cagr * 100, 1),
            "maxDD%": round(dd * 100, 1), "final": round(curve.iloc[-1], 0)}
