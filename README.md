# Dragon Bot — Crypto Futures Signal Scanner v5.0

Scans top 400 coins by 24h volume. Fires Telegram alerts with exact ticker, leverage, size, entry, SL, TP1/2/3. Runs 24/7 on Railway.

---

## Repo Structure

```
crypto_scanner_bot.py     ← Live bot — deploy this to Railway
backtest_simulator.py     ← Run locally to validate on history
requirements.txt          ← Pinned dependencies
Procfile                  ← Tells Railway what to run
railway.json              ← Railway build + restart config
runtime.txt               ← Pins Python 3.11
.gitignore                ← Keeps .env out of git
README.md                 ← This file
```

NEVER commit .env — it is in .gitignore by default.

---

## One-Time Local Setup

1. Install deps:
   pip install -r requirements.txt

2. Create .env in same folder as the scripts:
   TELEGRAM_TOKEN=your_bot_token
   TELEGRAM_CHAT_ID=your_chat_id

   Get token: Telegram -> @BotFather -> /newbot
   Get chat ID: Telegram -> @userinfobot

3. Set your account size in crypto_scanner_bot.py line ~59:
   ACCOUNT_SIZE = 10000  <- your actual futures account in USD

4. Test locally:
   python crypto_scanner_bot.py

---

## Backtesting (run locally, not on Railway)

   python backtest_simulator.py

Key config at top of backtest_simulator.py:
   STARTING_WALLET = 500
   LOOKBACK_DAYS   = 90
   TOP_N_BACKTEST  = 30
   SEND_SIGNALS    = False  <- set True to replay to Telegram

---

## GitHub Setup

If starting fresh:
   git init
   git add .
   git commit -m "Volatility Harvester v5.0"
   git branch -M main
   git remote add origin https://github.com/YOUR_USERNAME/YOUR_REPO.git
   git push -u origin main

To push updates:
   git add .
   git commit -m "describe your change"
   git push

Required files at repo root:
   crypto_scanner_bot.py, requirements.txt, Procfile,
   railway.json, runtime.txt, .gitignore

---

## Railway Deployment

Step 1 — Connect repo:
   1. Go to railway.app -> New Project
   2. Deploy from GitHub repo -> select your repo
   3. Railway auto-detects Procfile and railway.json

Step 2 — Add environment variables (CRITICAL):
   Railway dashboard -> your service -> Variables tab
   Add:  TELEGRAM_TOKEN   = your_token
         TELEGRAM_CHAT_ID = your_chat_id
   Click Deploy

Step 3 — Verify:
   - Railway Logs tab -> scan cycles should appear
   - Telegram -> startup message within 60 seconds
   - Hourly heartbeat shows bot status + risk levels

---

## Always-Online Setup

Auto-restart: railway.json sets restart on failure (10 retries).
Auto-redeploy: every git push triggers Railway redeploy (~60s).
Monitoring: hourly Telegram heartbeat + Railway logs tab.

---

## Signal Format (what you receive on Telegram)

   1. TICKER    SOL/USDT  (SHORT)
   2. LEVERAGE  5x  (ATR 3.76% / HIGH volatility)
   3. SIZE      $2,214 notional · $443 margin · $150 risk
   4. ENTRY     $85.00
   5. SL        $90.76  (6.78% / 1.8xATR)
   6. TPs       TP1 $81.16 -> 35%
                TP2 $74.50 -> 45%  R/R 1.82x  [FVG midpoint]
                TP3 $68.25 -> 20%  (runner)

---

## Automated Risk Guards

   Daily loss >5%       -> halt all signals 24h
   Daily profit 5R      -> protect gains, stop signaling
   Open risk >3%        -> skip new signals
   30min before CPI/FOMC -> blackout, suppress signals

---

## Disclaimer

Signals only. Does not execute trades. Always use your own judgment.
