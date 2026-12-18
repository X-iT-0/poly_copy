# poly-copy: Project Report

*Prepared 15 December 2026 · branch `nex-work` · package version 2.0.0*

## 1. Summary

**poly-copy** is a Node.js bot that copies the trades of chosen Polymarket wallets in real time. When a target wallet buys or sells an outcome token, the bot places a matching order from your own wallet within milliseconds. It sizes each order by rules you set and limits it with price and position caps.

It also includes:
- a local web dashboard that **paper-trades** any number of wallets against the real order book, so a target can be judged before money goes in
- Telegram alerts
- detailed execution logs

**Current state:**
- The code is complete and working. It typechecks, builds, and connects to the live exchange.
- It is **configured for live trading** (`DRY_RUN=false`) on Polymarket's production exchange (Polygon mainnet), through an HTTP proxy.
- It ran today: it connected, read target positions, and watched feeds. **No trades have been copied yet**, and the trade and result logs are empty.
- The trading wallet holds **$1.86 USDC**. That is enough for one minimum-size ($1) order.

The main risks are in the configuration, not the code: copy size, slippage limit and wallet balance (section 7). The README has fallen behind the code in a few places, and there are no automated tests.

---

## 2. What the bot does, end to end

```
Target wallet trades on Polymarket
        │
        ▼
┌──────────────────────────┐    ┌──────────────────────────┐
│ RTDS activity WebSocket  │    │ Data-API REST poll (2 s) │
│ (primary, real time)     │    │ (backstop for gaps)      │
└────────────┬─────────────┘    └────────────┬─────────────┘
             └──────────┬────────────────────┘
                        ▼
              TargetWatcher (watcher.js)
              • filters to watched wallets
              • drops fills older than 120 s
              • dedups across both feeds (seen.js)
                        │
                        ▼
              onTargetTrade (index.js)
              • live target? → copy  │ dashboard-only? → simulator only
              • per-(target, token) work lanes
                        │
          ┌─────────────┴─────────────┐
          ▼                           ▼
       copyBuy                     copySell
  • dust / price-band filters   • proportional or full exit
  • size = % of target USD      • only shares copied from
  • clamp to min/max/position     that target
          │                           │
          └─────────────┬─────────────┘
                        ▼
              Executor (executor.js)
              • sign FAK order locally (cached market metadata)
              • POST straight to CLOB over a warm keep-alive socket
              • retry once on wrong order version / tick / neg-risk
                        │
                        ▼
      Book (positions, PnL) · ExecLog · Logger · Telegram · Dashboard
```

### 2.1 Detecting target trades
- **Primary feed:** the Polymarket real-time data socket (`wss://ws-live-data.polymarket.com`), `activity` topic, events `orders_matched` and `trades`. Polymarket reports a match before it settles on-chain, so this is the earliest public signal of a fill.
- **Speed tricks:** almost every message belongs to someone else. The watcher checks the raw text for a watched address before running the JSON parser. Compression and UTF-8 checks are off. A ping is sent every 5 s, and the socket is forced to reconnect if it goes quiet.
- **Backstop:** the Data API `/activity` endpoint is polled every 2 s (`POLL_INTERVAL_MS`).
- **Deduplication:** a persistent seen-set (`logs/seen.json`) keys each fill by transaction, token, side, price, size and time. Whichever feed reports a fill first claims it. A fill is never copied twice, even across restarts.
- **Staleness guard:** fills older than `MAX_FILL_AGE_SEC` (120 s) are ignored. This stops reconnect replays from triggering orders into markets that have already moved.

### 2.2 Sizing a copy

| Mode | Buy size | Sell size |
|---|---|---|
| Percent (`FIXED=false`) | target USD × tier % (or flat %) × `FINAL_PERCENT` | Proportional: the fraction of their position the target sold. Full: close everything |
| Fixed (`FIXED=true`) | always `FIXED_AMOUNT` USD | proportional to the target USD you mirrored |

After sizing, every buy goes through these rules:
- **Dust filter:** target buys under `MIN_TARGET_BUY_USD` are skipped, or bumped up to the minimum if `COPY_SMALL_BUYS=true`.
- **Per-target price band:** `TARGET_N_PRICE_MIN` to `TARGET_N_PRICE_MAX`.
- **Per-trade clamp:** `MIN_POSITION_USD` to `MAX_POSITION_USD`.
- **Per-token cap:** total open value per token is capped at `MAX_POSITION_USD`, across all targets. In-flight buys reserve their room first, so parallel buys can't overshoot the cap.

Sells only touch shares copied *from that target*. Target positions are seeded from the Data API at startup, so a proportional sell works even if the target opened the position before the bot started.

### 2.3 Placing orders
- **Fast mode (default):** a fill-and-kill (FAK) order, limited to the target's price ± `MAX_SLIPPAGE_CENTS`. The bot never refuses a trade based on its own copy of the book: it posts the order and lets the exchange decide. A miss costs one round trip.
- **Latency work:**
  - Market metadata (tick size, neg-risk, order version) is prefetched for active crypto up/down windows every 20 s, and for every market a target holds.
  - Orders are signed locally and POSTed with a hand-rolled L2 HMAC header on a dedicated keep-alive connection pool (4 connections), kept warm by a request to `/ok` every 2 s.
  - Logging, Telegram and fill confirmation are deferred, so they never delay the next order.
- **Self-correction:** if an order is rejected for the wrong exchange version, the bot re-signs it for the other version (Protocol V2 `positionID` or CTF `tokenID`) and remembers which worked. It also retries after a tick-size or neg-risk rejection, using freshly fetched metadata.
- **Delayed matches:** when the exchange answers "delayed", the bot books the fill tentatively and confirms it later from the user feed and the trades endpoint. It corrects shares and cost if the final fill differs.
- **Patient mode (`PASSIVE_MODE=true`, off):** places a post-only maker order at the target's price and works it for `PASSIVE_WAIT_MS`, then crosses the spread if `PASSIVE_FALLBACK` allows. It never pays more than the target did, but misses fast markets.
- **Dry run:** walks the real order book level by level up to the limit and charges Polymarket's real taker fee, so simulated PnL is close to what live trading would produce.

### 2.4 After the trade
- **Positions and PnL:** `book.js` tracks average cost, realized PnL and what each target holds, in `logs/state.json`.
- **Market resolution:** the market WebSocket, plus a REST check every 60 s, detects resolved markets. Open positions are closed in the books at 1 or 0, and a "REDEEM" Telegram alert is sent.
- **Shutdown:** on SIGINT or SIGTERM, resting orders are cancelled and all state is written to disk.

---

## 3. Paper-trading dashboard

A local web app at `http://127.0.0.1:4600` (`ui/index.html`, served by `server.js`, data from `sim.js`).

- **Copy wallets:** each one paper-trades one target with its own settings: deposit, copy delay, % or fixed sizing, min/max per trade, max per market, slippage, price band, sell mode and fees.
- **Realistic fills:** simulated against the **real order book at the moment the delayed copy fires**, so thin or moving books produce partial fills or misses, as they would live.
- **Executions tab:** each target fill next to the live bot's copy. It shows price, shares, USD, the book at detection and execution, slippage and lag.
- **Security:** the server binds to localhost only and checks Host and Origin headers, because the process holds the private key. To view it remotely, use an SSH tunnel.

When the bot last ran, two paused copy wallets were created for the `.env` targets, and the watch list grew to five wallets as dashboard targets were added.

---

## 4. Codebase

| Area | File | Lines | Purpose |
|---|---|---|---|
| Entry / orchestration | `src/index.js` | 630 | Startup, copy buy/sell logic, lanes, resolution, shutdown |
| Execution | `src/executor.js` | 1,069 | CLOB client, signing, fast FAK path, patient mode, dry-run, confirmations |
| Position book | `src/book.js` | 465 | Positions, reservations, per-target shares, PnL, corrections |
| Simulator | `src/sim.js` | 786 | Dashboard copy wallets, delayed paper fills, fees |
| Target feed | `src/watcher.js` | 213 | RTDS socket + REST poll, filtering, dedup hand-off |
| Market feed | `src/prices.js` | 206 | Best bid/offer, tick size, resolution events |
| User feed | `src/userfeed.js` | 194 | Our own order/trade events (live mode) |
| Telegram | `src/telegram.js` | 280 | Fill / close / redeem alerts with timing and balances |
| Dashboard server | `src/server.js` | 210 | HTTP + WebSocket API for the UI |
| Execution log | `src/execlog.js` | 248 | Target-vs-copy records → `logs/executions.json` |
| Config | `src/config.js` | 263 | `.env` parsing and validation, per-target sizing |
| Order book utils | `src/orderbook.js` | 138 | Book fetch, depth walks, short-lived book cache |
| Fees | `src/fees.js` | 87 | Per-market taker fee schedules from Gamma |
| Dedup | `src/seen.js` | 128 | Persistent fill dedup across feeds and restarts |
| Proxy | `src/proxy.js` | 41 | Outbound HTTP proxy (`PROXY_URL`), new today |
| Misc | `env.js`, `logger.js`, `persist.js`, `dataapi.js` | 293 | `.env` loading, Eastern-time logs, debounced JSON, Data API |
| UI | `ui/index.html` | 702 | Dashboard single page |
| Tools | `tools/listen.js`, `tools/diag.js` | 61 | Watch a target's raw activity; socket diagnostics |

**Total ≈ 6,000 lines** of plain JavaScript (ES modules), type-checked with TypeScript (`tsc`, JSDoc) and compiled to `dist/` for pm2.

**Dependencies (runtime):**
- `@polymarket/clob-client-v2` ^1.3.1
- `viem` ^2.46 (signing)
- `ws` ^8.18
- `undici` ^7.16
- `axios` and `https-proxy-agent`, both added today for proxy support

**Runtime:** Node 24 or later (`node -v` gives 26.10.0 on this machine).

**History:** 11 commits, from "create" to US Eastern time logging. Recent work:
- removed the third-party PolyNode feed in favour of Polymarket's own feeds
- added the Data API module, execution log and fee model
- tuned WebSocket latency

---

## 5. Running it

| Command | What it does |
|---|---|
| `npm start` | Run from source with `.env` |
| `npm run dry` | Same, with the `.env.dry` overlay forcing `DRY_RUN=true` |
| `npm run build` → `pm2 start ecosystem.config.cjs` | Production run under pm2 (`dist/`), auto-restart |
| `npm run listen` | Print a target's live activity only, no trading |
| `npm run diag` | Socket diagnostics |

**Log files in `logs/`:**
- `bot.log`: full activity
- `trades.log`: one line per copied buy or sell, target vs bot
- `skipped.log`: target trades not copied, with the reason
- `result.log`
- `state.json`: positions
- `sim.json`: dashboard wallets
- `seen.json`: dedup
- `executions.json`: execution records

---

## 6. Current configuration (live `.env`, secrets omitted)

| Setting | Value | Note |
|---|---|---|
| Account | deposit wallet `0xddc2…D725`, signer `0xd2db…f9db`, `SIGNATURE_TYPE=3` (POLY_1271) | Correct for new accounts |
| Exchange | `clob.polymarket.com`, Polygon mainnet | Production exchange (see 6.1) |
| Proxy | `PROXY_URL` set (`202.47.89.97:6010`, Indonesia) | Required: the host's direct IP is US and geoblocked |
| Mode | `DRY_RUN=false`, fast FAK | **Live trading** |
| Targets | 2: `0xdda1…adee`, `0xe1bd…f159` | Each copied at **100%**, price band 0–99¢ |
| Position caps | $1.01 – $200 per token | |
| Slippage | `MAX_SLIPPAGE_CENTS=100` | **No price protection** |
| Sell mode | proportional | |
| Dust | skip target buys < $1 | |
| Telegram | on, 1 chat | |
| Balance | **$1.86 USDC** | |

### 6.1 About "NEX"
The README and code comments say "NEX", but the bot does **not** connect to Polymarket's NEX sandbox. NEX is currently a test exchange:
- it runs on the Polygon Amoy test chain with test funds
- it has separate addresses (`nex.preprod…polymarket.sh`)
- it needs approval to join and an allowlisted IP

The bot trades on the production exchange. That is correct for copying real wallets: the targets' trades only exist on production.

### 6.2 Network and geoblocking
Seen from this machine, Polymarket reports a US IP and returns `blocked: true`. All REST, RPC and order traffic now goes through the configured proxy, which Polymarket sees as Indonesia, unblocked. The WebSocket feeds stay direct, because they are read-only and not geoblocked. Measured cost of the proxy:

| Path | Order-endpoint round trip |
|---|---|
| Direct (blocked for trading) | ~140 ms |
| Via proxy, connection already open | ~400 ms |
| Via proxy, first request | 1–2 s |

The 2-second keep-alive keeps the order connection open, so live orders should mostly see the ~400 ms figure.

---

## 7. Risks and issues

### High
1. **Copy size vs balance.** Both targets are copied at 100% of their trade value, up to $200 per token, but the wallet holds $1.86. Most buys will be rejected for "not enough balance". Fund the wallet, or reduce the copy % / switch to `FIXED=true`. The previous `env` file used 0.01% copy.
2. **No slippage protection.** At `MAX_SLIPPAGE_CENTS=100`, a buy can fill at up to 99.9¢ and a sell at down to 0.1¢. The bot warns about this at every startup. 2–5¢ is a typical range.
3. **Secrets in plain-text files.**
   - The file `env` (no dot) holds the private key and is **not** git-ignored. A `git add .` would commit it.
   - `.env.example`, which *is* committed, contains a real Telegram bot token and chat ID.

   Delete `env` or ignore it, put a placeholder in `.env.example`, and rotate the bot token if this repo has been pushed anywhere.

### Medium
4. **Resolved markets are closed only in the bot's own records.** On resolution, the bot records the close and sends a "REDEEM" alert, but it does **not** send an on-chain redeem. Winning shares stay unredeemed until claimed on polymarket.com.
5. **Proxy latency.** About 260 ms extra per order puts the bot behind faster copiers in quick markets (e.g. 5-minute crypto windows). A server outside the geoblock, close to Polymarket's infrastructure, would remove both the proxy and its latency.
6. **No automated tests.** Sizing, reservation, proportional-sell and PnL logic in `book.js` is intricate and money-handling. It is tested only by running.

### Low
7. **README is out of date in places:**
   - `SIGNATURE_TYPE` is listed without option 3.
   - `BUY_COOLDOWN_MS` is documented, but the check is commented out in `copyBuy`.
   - It calls Node the "best fit for Windows", but the project is now run on macOS.
   - `PROXY_URL` is not documented.
8. **Unused settings.** `POLYMARKET_RELAYER_API_KEY` and `POLYMARKET_RELAYER_API_KEY_ADDRESS` are not read by any code.
9. **Legacy SDK.** Polymarket now calls `@polymarket/clob-client-v2` legacy and recommends `@polymarket/client`. It still works on production; migration can wait.
10. **Uncommitted work.** The executor typing change, the proxy support and dependency updates are not committed.

---

## 8. Recommendations

**Before relying on live trading:**
1. Fund the wallet to match the configured sizing, or scale the sizing down to the balance.
2. Set `MAX_SLIPPAGE_CENTS` to a real limit (e.g. 3).
3. Remove or ignore `env`, clean `.env.example`, and rotate the Telegram token if it was exposed.
4. Run with `npm run dry`, or watch the dashboard's paper wallets for each target, for a few sessions to check fill rates and PnL through the proxy.

**Next improvements:**
5. Add on-chain redemption of resolved positions, or a clear reminder to redeem manually.
6. Add unit tests for `book.js` sizing, reservations, proportional sells and PnL.
7. Update the README: proxy, signature type 3, the cooldown, NEX wording.
8. Plan the move to a non-geoblocked, low-latency host. It would remove the proxy and cut order latency by about two-thirds.
