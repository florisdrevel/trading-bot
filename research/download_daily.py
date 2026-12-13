import time, requests, pandas as pd, os
from concurrent.futures import ThreadPoolExecutor
import download as d
r = requests.get(d.BASE + "/api/v2/mix/market/tickers", params={"productType": "usdt-futures"}, timeout=20).json()["data"]
r = [x for x in r if x["symbol"].endswith("USDT")]
r.sort(key=lambda x: -float(x.get("usdtVolume") or x.get("quoteVolume") or 0))
top = [x["symbol"] for x in r[:60]]
# drop stablecoin / pegged / tokenised-stock contracts
skip = ("USDC", "FDUSD", "TUSD", "DAI", "USDE", "PAXG", "XAUT")
top = [s for s in top if not s.startswith(skip)][:50]
print("universe:", top, flush=True)
open("universe.txt", "w").write("\n".join(top))
def daily(sym):
    fn = os.path.join(d.OUT, f"{sym}_1D.pkl")
    if os.path.exists(fn): return
    start = pd.Timestamp("2019-12-01").value // 10**6
    end = int(time.time() * 1000); rows = []
    while end > start:
        x = d.get("/api/v2/mix/market/history-candles", {"symbol": sym, "productType": "usdt-futures",
                  "granularity": "1D", "limit": 200, "endTime": end})
        if not x: break
        rows = x + rows
        if int(x[0][0]) >= end: break
        end = int(x[0][0])
    if not rows: print(sym, "none"); return
    df = pd.DataFrame(rows, columns=["ts","o","h","l","c","v","qv"]).astype(float).drop_duplicates("ts").sort_values("ts")
    df.index = pd.to_datetime(df.ts, unit="ms"); df.drop(columns="ts").to_pickle(fn)
    print(sym, len(df), df.index[0].date(), flush=True)
with ThreadPoolExecutor(4) as ex: list(ex.map(daily, top))
print("DAILY DONE")
