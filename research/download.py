"""Download Bitget USDT-futures candles + funding history for the bot's coins."""
import os, sys, time, json, threading
from concurrent.futures import ThreadPoolExecutor
import requests, pandas as pd

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
os.makedirs(OUT, exist_ok=True)
BASE = "https://api.bitget.com"
COINS = ["BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT","XRPUSDT","ADAUSDT","AVAXUSDT","LINKUSDT",
         "DOGEUSDT","LTCUSDT","ARBUSDT","OPUSDT","INJUSDT","SUIUSDT","NEARUSDT","APTUSDT",
         "FETUSDT","UNIUSDT","AAVEUSDT","TAOUSDT"]
JOBS = [("5m", 365), ("1H", 1095)]
_rl = threading.Semaphore(8)
S = requests.Session()

def get(path, params):
    for attempt in range(6):
        with _rl:
            try:
                r = S.get(BASE + path, params=params, timeout=20)
                d = r.json()
                if d.get("code") == "00000":
                    time.sleep(0.12)
                    return d.get("data") or []
                if d.get("code") in ("429", "40001") or r.status_code == 429:
                    time.sleep(2 ** attempt); continue
                return None
            except Exception:
                time.sleep(2 ** attempt)
    return None

def candles(sym, gran, days):
    fn = os.path.join(OUT, f"{sym}_{gran}.pkl")
    if os.path.exists(fn):
        return
    start = (time.time() - days * 86400) * 1000
    end = int(time.time() * 1000)
    rows = []
    while end > start:
        d = get("/api/v2/mix/market/history-candles",
                {"symbol": sym, "productType": "usdt-futures", "granularity": gran,
                 "limit": 200, "endTime": end})
        if not d:
            break
        rows = d + rows
        first = int(d[0][0])
        if first >= end:
            break
        end = first
    if not rows:
        print(f"{sym} {gran}: no data", flush=True); return
    df = pd.DataFrame(rows, columns=["ts","o","h","l","c","v","qv"]).astype(float)
    df = df.drop_duplicates("ts").sort_values("ts")
    df = df[df.ts >= start]
    df.index = pd.to_datetime(df.ts, unit="ms"); df = df.drop(columns="ts")
    df.to_pickle(fn)
    print(f"{sym} {gran}: {len(df)} bars {df.index[0]} → {df.index[-1]}", flush=True)

def funding(sym):
    fn = os.path.join(OUT, f"{sym}_funding.pkl")
    if os.path.exists(fn):
        return
    rows, page = [], 1
    while page < 200:
        d = get("/api/v2/mix/market/history-fund-rate",
                {"symbol": sym, "productType": "usdt-futures", "pageSize": 100, "pageNo": page})
        if not d:
            break
        rows += d; page += 1
    if rows:
        df = pd.DataFrame(rows)
        df["ts"] = pd.to_datetime(df.fundingTime.astype(float), unit="ms")
        df["rate"] = df.fundingRate.astype(float)
        df = df[["ts", "rate"]].drop_duplicates("ts").sort_values("ts").set_index("ts")
        df.to_pickle(fn)
        print(f"{sym} funding: {len(df)} rows from {df.index[0]}", flush=True)

if __name__ == "__main__":
    tasks = [(candles, (s, g, d)) for g, d in JOBS for s in COINS] + [(funding, (s,)) for s in COINS]
    with ThreadPoolExecutor(6) as ex:
        list(ex.map(lambda t: t[0](*t[1]), tasks))
    print("DONE", flush=True)
