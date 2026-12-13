"""Hourly candles from Dec 2021 up to where research/download.py's 3 years
begin, saved to research/data_early/. Bitget keeps ~17,800 hourly bars."""
import time, requests, pandas as pd, os, glob
D = os.path.dirname(os.path.abspath(__file__))
os.makedirs(os.path.join(D, "data_early"), exist_ok=True)
from concurrent.futures import ThreadPoolExecutor
START = int(pd.Timestamp("2021-12-01").value // 10**6)
def get(sym):
    fn = os.path.join(D, "data_early", f"{sym}_1H.pkl")
    if os.path.exists(fn): return
    cur = pd.read_pickle(os.path.join(D, "data", f"{sym}_1H.pkl"))
    end = int(cur.index[0].value // 10**6) - 1; rows = []
    while end > START:
        d = None
        for a in range(5):
            try:
                d = requests.get("https://api.bitget.com/api/v2/mix/market/history-candles",
                    params={"symbol": sym, "productType": "usdt-futures", "granularity": "1H", "limit": 200, "endTime": end},
                    timeout=20).json().get("data"); break
            except Exception: time.sleep(2 + a)
        if not d: break
        rows += d; end = int(min(float(x[0]) for x in d)) - 1; time.sleep(0.1)
    if not rows: print(sym, "none", flush=True); return
    df = pd.DataFrame([x[:7] for x in rows], columns=["ts","o","h","l","c","v","qv"]).astype(float).drop_duplicates("ts").sort_values("ts")
    df.index = pd.to_datetime(df.ts, unit="ms"); df = df.drop(columns="ts"); df.to_pickle(fn)
    print(sym, len(df), df.index[0].date(), df.index[-1], flush=True)
syms = [os.path.basename(f)[:-7] for f in glob.glob(os.path.join(D, "data", "*_1H.pkl"))]
with ThreadPoolExecutor(5) as ex: list(ex.map(get, syms))
print("DONE")
