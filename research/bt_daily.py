"""
Daily portfolio strategies on Bitget USDT perps, 2020-2026.

Mechanics (all strategies):
- Positions are decided on the CLOSE of day t-1 and earn day t's close-to-close
  return. No look-ahead: every signal uses data up to t-1 only.
- Costs: |change in weight| × (taker 0.06% + slippage 0.03%) on every rebalance.
- Funding: 0.01% per 8h (0.03%/day) charged on long notional, credited on short
  notional (Bitget's baseline rate; real funding history only exists for 90 days).
- A coin enters the universe 60 days after its listing (avoids launch chaos).
- Weights are risk-scaled: each position targets the same volatility; the whole
  book is then scaled to TARGET_VOL annualised (estimated on trailing returns),
  gross leverage capped at MAX_GROSS.

Findings (44 liquid perps, 2021 – Dec 2026; survivorship bias: today's top coins):
- Only momentum works. Time-series momentum (sign of 10/20/40-day returns,
  long-short): Sharpe ~1.1 on 16:00-UTC daily closes, but ~0.7 on 00:00-UTC
  closes over 2022–2026 and ~0.5–0.8 on the bot's 20 coins since 2024 depending
  on the close hour. A realistic Sharpe is ~0.8 with drawdowns of 35–50%.
- It loses most of its edge if executed a day late, and its monthly returns
  are 0.5–0.7 correlated with the 4h TREND strategy (the same trend factor).
  50/50 with TREND lifts monthly Sharpe from ~0.75 to ~0.85 — not built yet;
  it would need its own Bitget sub-account (one-way positions would merge).
- Cross-sectional momentum: Sharpe ~0.4–0.6. Short-term reversal (buy the
  1–3 day losers): strongly negative, every year.
"""
import os, glob, numpy as np, pandas as pd
D = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
COST = 0.0009; FUND_DAY = 0.0003; TARGET_VOL = 0.40; MAX_GROSS = 3.0

STOCKS = {"SOXL","EWY","BTW","POWER","RIVER","KORU","AT","NVDA","SOXS","XAU","PONS","OPENAI","MSTR",
          "EVAA","ANT","MU","FIGHT","CRCL","ICNT","SNDK","GIGGLE","SKYAI","QQQ","PIEVERSE","SPCX","TSLA"}

def load_panel():
    closes, highs, lows = {}, {}, {}
    for fn in glob.glob(os.path.join(D, "*_1D.pkl")):
        sym = os.path.basename(fn)[:-7]
        if sym.replace("USDT", "") in STOCKS:
            continue
        df = pd.read_pickle(fn)
        if len(df) < 400:
            continue
        df = df.iloc[60:]                      # skip first 60 days after listing
        closes[sym], highs[sym], lows[sym] = df.c, df.h, df.l
    C = pd.DataFrame(closes).sort_index()
    return C, pd.DataFrame(highs).reindex(C.index), pd.DataFrame(lows).reindex(C.index)

def run_weights(W, R, label=""):
    """W: target weights decided at close t (apply to t+1). R: daily returns."""
    W = W.fillna(0)
    # per-asset vol already in W; portfolio vol targeting on trailing realised
    raw = (W.shift(1) * R).sum(axis=1)
    pv = raw.rolling(60, min_periods=30).std() * np.sqrt(365)
    scale = (TARGET_VOL / pv).clip(upper=10).shift(1).fillna(0)
    Wt = W.mul(scale, axis=0)
    gross = Wt.abs().sum(axis=1)
    Wt = Wt.div(np.maximum(gross / MAX_GROSS, 1), axis=0)
    Wp = Wt.shift(1).fillna(0)                 # held during day t
    ret = (Wp * R).sum(axis=1)
    turn = (Wt - Wt.shift(1)).abs().sum(axis=1).shift(1).fillna(0)
    fund = -(Wp.clip(lower=0).sum(axis=1) - (-Wp.clip(upper=0)).sum(axis=1)) * FUND_DAY
    net = ret - turn * COST + fund
    return net, Wt

def perf(net, label=""):
    net = net[net.index >= "2021-01-01"].dropna()
    eq = (1 + net).cumprod()
    yrs = (net.index[-1] - net.index[0]).days / 365
    cagr = eq.iloc[-1] ** (1 / yrs) - 1
    vol = net.std() * np.sqrt(365)
    sharpe = net.mean() / net.std() * np.sqrt(365) if net.std() > 0 else 0
    dd = (eq / eq.cummax() - 1).min()
    by = {y: round(((1 + g).prod() - 1) * 100) for y, g in net.groupby(net.index.year)}
    return {"label": label, "CAGR%": round(cagr * 100, 1), "vol%": round(vol * 100),
            "Sharpe": round(sharpe, 2), "maxDD%": round(dd * 100, 1), "years%": by}

def vol_scaled(sig, R, lb=30):
    sv = R.rolling(lb, min_periods=20).std() * np.sqrt(365)
    w = sig / sv
    n = sig.abs().gt(0).sum(axis=1).replace(0, np.nan)
    return w.div(n, axis=0)

# ── strategies ──────────────────────────────────────────────────────
def tsmom(C, R, lookbacks=(20, 60, 120), long_only=False):
    """Time-series momentum: sign of the trailing L-day return, averaged over L."""
    s = sum(np.sign(C / C.shift(L) - 1) for L in lookbacks) / len(lookbacks)
    if long_only: s = s.clip(lower=0)
    return vol_scaled(s, R)

def xsmom(C, R, L=30, k=5, rebalance=7):
    """Cross-sectional momentum: long top-k, short bottom-k by L-day return,
    rebalanced weekly."""
    m = C / C.shift(L) - 1
    rk = m.rank(axis=1)
    n = m.notna().sum(axis=1)
    s = (rk > (n - k).values[:, None]).astype(float) - (rk <= k).astype(float)
    s = s.where(m.notna(), 0)
    s = s.iloc[::rebalance].reindex(s.index, method="ffill")
    return vol_scaled(s, R)

def donchian_daily(C, H, Lw, N=20, exit_N=10):
    """Daily Donchian: long on close > N-day high, exit on close < exit_N-day
    low (mirror for shorts). Stateful per coin."""
    hiN = H.rolling(N).max().shift(1); loN = Lw.rolling(N).min().shift(1)
    hiX = H.rolling(exit_N).max().shift(1); loX = Lw.rolling(exit_N).min().shift(1)
    pos = pd.DataFrame(0.0, index=C.index, columns=C.columns)
    for col in C.columns:
        p = 0.0; c = C[col].values; out = np.zeros(len(c))
        for t in range(len(c)):
            if not np.isfinite(c[t]): p = 0.0
            elif p == 0:
                if c[t] > hiN[col].iat[t]: p = 1.0
                elif c[t] < loN[col].iat[t]: p = -1.0
            elif p == 1 and c[t] < loX[col].iat[t]: p = 0.0
            elif p == -1 and c[t] > hiX[col].iat[t]: p = 0.0
            out[t] = p
        pos[col] = out
    return pos

def st_reversal(C, R, L=3, k=5):
    """Short-term cross-sectional reversal: long the k worst, short the k best
    over the last L days."""
    m = C / C.shift(L) - 1
    rk = m.rank(axis=1); n = m.notna().sum(axis=1)
    s = (rk <= k).astype(float) - (rk > (n - k).values[:, None]).astype(float)
    return vol_scaled(s.where(m.notna(), 0), R)

if __name__ == "__main__":
    C, H, Lw = load_panel()
    R = C.pct_change().clip(-0.9, 3)
    print(f"universe: {C.shape[1]} coins, {C.index[0].date()} → {C.index[-1].date()}")
    print(f"coins with data by year: " + str({y: int(C[C.index.year == y].notna().any().sum()) for y in range(2020, 2027)}))
    res = []
    bench = R["BTCUSDT"].copy(); res.append(perf(bench.fillna(0), "BTC buy&hold (unlevered)"))
    ew = R.mean(axis=1); res.append(perf(ew.fillna(0), "Equal-weight alt basket (unlevered)"))
    for name, W in [
        ("TSMOM 20/60/120 long-short", tsmom(C, R)),
        ("TSMOM 20/60/120 long-only", tsmom(C, R, long_only=True)),
        ("TSMOM 10/20/40 long-short", tsmom(C, R, (10, 20, 40))),
        ("TSMOM 60/120/240 long-short", tsmom(C, R, (60, 120, 240))),
        ("XSMOM 30d top/bottom 5 weekly", xsmom(C, R)),
        ("XSMOM 7d top/bottom 5 weekly", xsmom(C, R, L=7)),
        ("Donchian daily 20/10", vol_scaled(donchian_daily(C, H, Lw, 20, 10), R)),
        ("Donchian daily 55/20", vol_scaled(donchian_daily(C, H, Lw, 55, 20), R)),
        ("ST reversal 3d top/bottom 5", st_reversal(C, R)),
        ("ST reversal 1d top/bottom 5", st_reversal(C, R, L=1)),
    ]:
        net, _ = run_weights(W, R, name)
        res.append(perf(net, name)); net.to_pickle(os.path.join(os.path.dirname(D), f"daily_{name.split()[0]}_{abs(hash(name))%1000}.pkl"))
    pd.set_option("display.width", 250); pd.set_option("display.max_colwidth", 80)
    print(pd.DataFrame(res).to_string(index=False))
